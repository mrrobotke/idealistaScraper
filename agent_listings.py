from scrapfly import ScrapflyClient, ScrapeConfig, ScrapeApiResponse
from typing import Dict, Optional, List, Tuple
import uuid
import json
import os
from dotenv import load_dotenv
from bs4 import BeautifulSoup
import re
from urllib.parse import urljoin
import math
import asyncio
from concurrent.futures import ThreadPoolExecutor
import logging
from dataclasses import dataclass
from queue import Queue
from typing import Set, Dict, List, Optional, Tuple
import threading
from property_details import PropertyDetailsScraper
import pickle
from datetime import datetime
import aiofiles
from pathlib import Path
from session_manager import SessionManager
# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def load_configs() -> Dict:
    """Load Scrapfly configurations from JSON file."""
    config_path = os.path.join("configs", "scrapfly_configs.json")
    with open(config_path, "r") as f:
        return json.load(f)

def extract_property_urls(html_content: str, base_pattern: str) -> List[str]:
    """Extract property URLs from HTML content."""
    soup = BeautifulSoup(html_content, 'html.parser')
    base_url = "https://www.idealista.com"
    
    property_urls = []
    for link in soup.find_all('a', href=re.compile(f"{base_pattern}/inmueble/\\d+")):
        full_url = urljoin(base_url, link['href'])
        if full_url not in property_urls:
            property_urls.append(full_url)
    
    return property_urls

def extract_property_count(html_content: str) -> int:
    """Extract total number of properties from title."""
    soup = BeautifulSoup(html_content, 'html.parser')
    title = soup.find('title')
    if title:
        match = re.search(r'(\d+)\s+houses?.*(?:for sale|for rent)', title.text)
        if match:
            count = int(match.group(1))
            logger.info(f"Found {count} properties in title: {title.text.strip()}")
            return count
    logger.warning("No property count found in title")
    return 0

def generate_pagination_urls(base_url: str, total_properties: int) -> List[str]:
    """Generate pagination URLs based on total properties."""
    if total_properties <= 30:
        return [base_url]
    
    total_pages = math.ceil(total_properties / 30)
    urls = [base_url]  # First page
    for page in range(2, total_pages + 1):
        urls.append(f"{base_url}pagina-{page}.htm")
    return urls

async def scrape_property_type(
    scrapfly: ScrapflyClient,
    base_url: str,
    property_type: str,
    base_config: Dict,
    available_concurrency: int
) -> Tuple[List[str], int]:
    """Scrape properties for a specific type (rental or resale)."""
    url = f"{base_url}/{property_type}-viviendas/"
    logger.info(f"Starting {property_type} property scraping from: {url}")
    
    # Initial request to get property count
    initial_config = base_config.copy()
    initial_config["session"] = str(uuid.uuid4())
    result = scrapfly.scrape(ScrapeConfig(
        url=url,
        **initial_config
    ))
    
    total_properties = extract_property_count(result.content)
    if total_properties == 0:
        logger.warning(f"No {property_type} properties found")
        return [], 0

    # Generate pagination URLs
    pagination_urls = generate_pagination_urls(url, total_properties)
    total_pages = len(pagination_urls)
    logger.info(f"Found {total_properties} {property_type} properties across {total_pages} pages")
    
    # Calculate concurrency based on available slots
    batch_size = min(total_pages, available_concurrency)
    logger.info(f"Using batch size of {batch_size} for {property_type} properties")
    
    all_property_urls = []
    
    # Process URLs in batches
    for i in range(0, len(pagination_urls), batch_size):
        batch_urls = pagination_urls[i:i + batch_size]
        logger.info(f"Scraping {property_type} batch: pages {i+1} to {i+len(batch_urls)}")
        
        scrape_configs = [
            ScrapeConfig(
                url=batch_url,
                **{**base_config, "session": str(uuid.uuid4())}
            )
            for batch_url in batch_urls
        ]
        
        results = await asyncio.gather(*[
            scrapfly.async_scrape(config)
            for config in scrape_configs
        ])
        
        for result in results:
            agent_pattern = "/en/pro/([^/]+)/"
            agent_match = re.search(agent_pattern, url)
            base_pattern = f"/en/pro/{agent_match.group(1)}" if agent_match else "/en/pro"
            property_urls = extract_property_urls(result.content, base_pattern)
            logger.info(f"Found {len(property_urls)} {property_type} properties on page")
            all_property_urls.extend(property_urls)
    
    logger.info(f"Completed {property_type} scraping. Total properties found: {len(all_property_urls)}")
    return all_property_urls, total_properties

@dataclass
class AgentProgress:
    """Track progress for an agent's scraping."""
    url: str
    rental_urls: List[str] = None
    resale_urls: List[str] = None
    rental_processed: bool = False
    resale_processed: bool = False
    last_updated: datetime = None
    content_cached: bool = False
    has_rental: bool = None  # Track if agent has rental properties
    has_resale: bool = None  # Track if agent has resale properties

@dataclass
class ScrapflyWorker:
    """Represents a Scrapfly client worker with its API key and current task."""
    key: str
    client: ScrapflyClient
    current_agent: Optional[str] = None
    is_busy: bool = False
    session_id: Optional[str] = None

    async def initialize_session(self, target_url: str) -> None:
        """Initialize worker's session."""
        self.session_id = str(uuid.uuid4())
        logger.info(f"Worker {self.key[-6:]} initialized with session {self.session_id}")

class AgentCache:
    """Manages caching for agent data and content."""
    
    def __init__(self, base_dir: str = "output/cache"):
        self.base_dir = Path(base_dir)
        self.agents_dir = self.base_dir / "agents"
        self.listings_dir = self.base_dir / "listings"
        self.pages_dir = self.base_dir / "pages"
        
        # Create cache directories
        for directory in [self.agents_dir, self.listings_dir, self.pages_dir]:
            directory.mkdir(parents=True, exist_ok=True)
            
        logger.info("Initialized agent cache system")
        
    def get_agent_cache_dir(self, agent_oid: str) -> Path:
        """Get cache directory for specific agent."""
        return self.agents_dir / agent_oid
        
    async def cache_agent_content(self, agent_oid: str, url: str, content: str, page_type: str = "main"):
        """Cache agent page content."""
        agent_dir = self.get_agent_cache_dir(agent_oid)
        agent_dir.mkdir(exist_ok=True)
        
        cache_file = agent_dir / f"{page_type}_{uuid.uuid4()}.html"
        cache_data = {
            'url': url,
            'content': content,
            'page_type': page_type,
            'timestamp': datetime.now().isoformat()
        }
        
        async with aiofiles.open(cache_file, 'w', encoding='utf-8') as f:
            await f.write(json.dumps(cache_data, ensure_ascii=False))
        
        logger.info(f"Cached {page_type} content for agent {agent_oid}")
        
    async def cache_agent_listings(self, agent_oid: str, listings_data: Dict):
        """Cache agent listings data with property type information."""
        # Separate rental and resale listings
        rental_file = self.listings_dir / f"{agent_oid}_rental_listings.json"
        resale_file = self.listings_dir / f"{agent_oid}_resale_listings.json"
        
        # Save rental listings
        if listings_data.get("rental", {}).get("listings"):
            async with aiofiles.open(rental_file, 'w', encoding='utf-8') as f:
                await f.write(json.dumps({
                    'type': 'rental',
                    'data': listings_data["rental"],
                    'timestamp': datetime.now().isoformat()
                }, ensure_ascii=False))
        
        # Save resale listings
        if listings_data.get("resale", {}).get("listings"):
            async with aiofiles.open(resale_file, 'w', encoding='utf-8') as f:
                await f.write(json.dumps({
                    'type': 'resale',
                    'data': listings_data["resale"],
                    'timestamp': datetime.now().isoformat()
                }, ensure_ascii=False))
        
        logger.info(f"Cached listings data for agent {agent_oid}")
        
    async def get_cached_content(self, agent_oid: str, url: str) -> Optional[str]:
        """Get cached content for an agent URL."""
        agent_dir = self.get_agent_cache_dir(agent_oid)
        if not agent_dir.exists():
            return None
            
        for cache_file in agent_dir.glob("*.html"):
            try:
                async with aiofiles.open(cache_file, 'r', encoding='utf-8') as f:
                    data = json.loads(await f.read())
                    if data['url'] == url:
                        logger.info(f"Using cached content for {url}")
                        return data['content']
            except Exception as e:
                logger.error(f"Error reading cache file {cache_file}: {e}")
                continue
        return None
        
    async def get_cached_listings(self, agent_oid: str) -> Optional[Dict]:
        """Get cached listings for an agent."""
        listings_file = self.listings_dir / f"{agent_oid}_listings.json"
        if not listings_file.exists():
            return None
            
        try:
            async with aiofiles.open(listings_file, 'r', encoding='utf-8') as f:
                data = json.loads(await f.read())
                logger.info(f"Using cached listings for agent {agent_oid}")
                return data['data']
        except Exception as e:
            logger.error(f"Error reading listings cache for agent {agent_oid}: {e}")
            return None

class AgentListingManager:
    """Manages multiple Scrapfly clients and distributes agent scraping tasks."""
    
    def __init__(self):
        """Initialize the manager with multiple Scrapfly clients."""
        load_dotenv()
        self.workers: List[ScrapflyWorker] = []
        self.task_queue: asyncio.Queue = asyncio.Queue()
        self.completed_agents: Set[str] = set()
        self.in_progress: Set[str] = set()
        self.lock = asyncio.Lock()
        self.results_lock = asyncio.Lock()
        
        # Load configurations
        configs = load_configs()
        self.base_config = configs["BASE_CONFIG"]
        self.base_config["headers"] = configs["BASE_HEADERS"]
        
        # Cache and progress tracking
        self.cache_dir = Path("output/cache/agents")
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.progress_file = self.cache_dir / "agent_progress.pkl"
        self.progress: Dict[str, AgentProgress] = self.load_progress()
        
        # Initialize session manager
        self.session_manager = SessionManager()
        
        # Initialize workers with API keys
        for i in range(1, 16):
            key = os.getenv(f"SCRAPFLY_KEY_{i}")
            if key:
                worker = ScrapflyWorker(
                    key=key,
                    client=ScrapflyClient(key=key)
                )
                self.workers.append(worker)
        
        logger.info(f"Initialized {len(self.workers)} Scrapfly workers")
        
        self.cache = AgentCache()
        
        # Track processed property URLs
        self.processed_rental_urls = set()
        self.processed_resale_urls = set()
        self.load_processed_properties()
        
        self.agent_cache = {}  # In-memory cache
        self.load_agent_cache()  # Load cache once at startup
        
    def load_progress(self) -> Dict[str, AgentProgress]:
        """Load progress from pickle file."""
        try:
            if self.progress_file.exists():
                with open(self.progress_file, 'rb') as f:
                    return pickle.load(f)
        except Exception as e:
            logger.error(f"Error loading progress: {e}")
        return {}

    async def save_progress(self):
        """Save progress to pickle file."""
        async with self.lock:
            try:
                with open(self.progress_file, 'wb') as f:
                    pickle.dump(self.progress, f)
            except Exception as e:
                logger.error(f"Error saving progress: {e}")

    async def cache_agent_content(self, agent_url: str, content: str):
        """Cache agent page content."""
        cache_file = self.cache_dir / f"{uuid.uuid4()}.html"
        async with aiofiles.open(cache_file, 'w', encoding='utf-8') as f:
            await f.write(json.dumps({
                'url': agent_url,
                'content': content,
                'timestamp': datetime.now().isoformat()
            }))
        return cache_file

    async def get_cached_content(self, agent_url: str) -> Optional[str]:
        """Get cached content for an agent."""
        for cache_file in self.cache_dir.glob("*.html"):
            try:
                async with aiofiles.open(cache_file, 'r', encoding='utf-8') as f:
                    data = json.loads(await f.read())
                    if data['url'] == agent_url:
                        return data['content']
            except Exception:
                continue
        return None

    async def load_agent_urls(self, file_path: str = "property_agents.jsonl") -> None:
        """Load agent URLs into the task queue."""
        try:
            async with aiofiles.open(file_path, 'r') as f:
                async for line in f:
                    agent_data = json.loads(line)
                    agent_url = agent_data["url"]
                    
                    # Check if agent needs processing
                    if agent_url not in self.progress or not self.is_agent_complete(agent_url):
                        # Store as tuple of (url, data)
                        await self.task_queue.put((agent_url, agent_data))
                        if agent_url not in self.progress:
                            self.progress[agent_url] = AgentProgress(url=agent_url)
                    
            logger.info(f"Loaded {self.task_queue.qsize()} agents that need processing")
        except Exception as e:
            logger.error(f"Error loading agent URLs: {e}")
            raise

    def is_agent_complete(self, agent_url: str) -> bool:
        """Check if an agent's processing is complete."""
        if agent_url not in self.progress:
            return False
        progress = self.progress[agent_url]
        return progress.rental_processed and progress.resale_processed

    async def check_cache_status(self, agent_url: str, agent_data: Dict) -> Dict:
        """Check cache status for an agent and determine next steps."""
        agent_oid = agent_data.get('owner', {}).get('$oid')
        if not agent_oid:
            return {
                'has_listings': False,
                'rental_urls': [],
                'resale_urls': [],
                'needs_scraping': True,
                'has_rental': None,
                'has_resale': None
            }

        logger.info(f"Checking cache status for agent {agent_oid}")
        
        # Construct correct paths for cache files
        cache_base = Path("output/cache/listings")  # Use correct base path
        rental_cache = cache_base / f"{agent_oid}_rental_listings.json"
        resale_cache = cache_base / f"{agent_oid}_resale_listings.json"
        
        logger.info(f"Checking rental cache: {rental_cache}")
        logger.info(f"Checking resale cache: {resale_cache}")
        
        rental_urls = []
        resale_urls = []
        has_listings = False
        has_rental = None
        has_resale = None
        
        # Check rental cache
        if rental_cache.exists():
            try:
                async with aiofiles.open(rental_cache, 'r') as f:
                    rental_data = json.loads(await f.read())
                    rental_urls = rental_data.get('data', {}).get('listings', [])
                    has_rental = bool(rental_urls)
                    logger.info(f"Found cached rental data for {agent_oid}: {len(rental_urls)} properties")
                    has_listings = True
            except Exception as e:
                logger.error(f"Error reading rental cache for {agent_oid}: {e}")
        else:
            logger.info(f"No rental cache found for {agent_oid}")
                
        # Check resale cache
        if resale_cache.exists():
            try:
                async with aiofiles.open(resale_cache, 'r') as f:
                    resale_data = json.loads(await f.read())
                    resale_urls = resale_data.get('data', {}).get('listings', [])
                    has_resale = bool(resale_urls)
                    logger.info(f"Found cached resale data for {agent_oid}: {len(resale_urls)} properties")
                    has_listings = True
            except Exception as e:
                logger.error(f"Error reading resale cache for {agent_oid}: {e}")
        else:
            logger.info(f"No resale cache found for {agent_oid}")

        # If we have cache data, we can skip scraping
        needs_scraping = not (rental_cache.exists() or resale_cache.exists())
        if not needs_scraping:
            logger.info(f"Using cached listings for agent {agent_oid}")
        else:
            logger.info(f"Need to scrape listings for agent {agent_oid}")

        return {
            'has_listings': has_listings,
            'rental_urls': rental_urls,
            'resale_urls': resale_urls,
            'needs_scraping': needs_scraping,
            'has_rental': has_rental,
            'has_resale': has_resale
        }

    def load_processed_properties(self):
        """Load already processed properties from output files."""
        try:
            # Load rental properties
            rental_file = "output/propli_rental_properties.jsonl"
            if os.path.exists(rental_file):
                with open(rental_file, 'r', encoding='utf-8') as f:
                    for line in f:
                        if line.strip():
                            try:
                                data = json.loads(line)
                                if 'propertyUrl' in data:
                                    self.processed_rental_urls.add(data['propertyUrl'])
                            except json.JSONDecodeError:
                                continue
                logger.info(f"Loaded {len(self.processed_rental_urls)} processed rental URLs")

            # Load resale properties
            resale_file = "output/propli_resale_properties.jsonl"
            if os.path.exists(resale_file):
                with open(resale_file, 'r', encoding='utf-8') as f:
                    for line in f:
                        if line.strip():
                            try:
                                data = json.loads(line)
                                if 'propertyUrl' in data:
                                    self.processed_resale_urls.add(data['propertyUrl'])
                            except json.JSONDecodeError:
                                continue
                logger.info(f"Loaded {len(self.processed_resale_urls)} processed resale URLs")

        except Exception as e:
            logger.error(f"Error loading processed properties: {e}")

    async def filter_unprocessed_urls(self, urls: List[str], property_type: str) -> List[str]:
        """Filter out already processed URLs."""
        if property_type == "rental":
            unprocessed = [url for url in urls if url not in self.processed_rental_urls]
            logger.info(f"Filtered rental URLs: {len(urls)} total, {len(unprocessed)} unprocessed")
            return unprocessed
        else:  # resale
            unprocessed = [url for url in urls if url not in self.processed_resale_urls]
            logger.info(f"Filtered resale URLs: {len(urls)} total, {len(unprocessed)} unprocessed")
            return unprocessed

    async def process_agent(self, worker: ScrapflyWorker, agent_url: str, agent_data: Dict) -> None:
        """Process a single agent's listings using a worker."""
        try:
            logger.info(f"Worker {worker.key[-6:]} starting agent: {agent_url}")
            worker.current_agent = agent_url
            worker.is_busy = True
            
            # Get agent OID
            agent_oid = agent_data.get('owner', {}).get('$oid')
            if not agent_oid:
                raise ValueError("Missing agent OID")
            
            # Check cache status
            cache_status = await self.check_cache_status(agent_url, agent_data)
            
            listings_data = None
            if cache_status['has_listings']:
                # Use cached listings directly
                listings_data = {
                    "rental": {
                        "listings": cache_status['rental_urls'],
                        "total_properties": len(cache_status['rental_urls'])
                    },
                    "resale": {
                        "listings": cache_status['resale_urls'],
                        "total_properties": len(cache_status['resale_urls'])
                    }
                }
                logger.info(f"Using cached listings for agent {agent_oid}")
            elif cache_status['needs_scraping']:
                # Only scrape if we need to
                await worker.initialize_session(agent_url)
                listings_data = await self.scrape_agent_listings(worker, agent_url)
                await self.cache.cache_agent_listings(agent_oid, listings_data)
                logger.info(f"Cached new listings for agent {agent_oid}")

            # Process properties if we have listings
            if listings_data:
                # Initialize property details scraper with proper config
                base_config = self.base_config.copy()
                base_config["session_sticky_proxy"] = True
                
                property_scraper = PropertyDetailsScraper(
                    worker.client,
                    self.session_manager,
                    base_config=base_config
                )
                
                # Filter and process rental properties
                if listings_data["rental"]["listings"]:
                    unprocessed_rentals = await self.filter_unprocessed_urls(
                        listings_data["rental"]["listings"],
                        "rental"
                    )
                    if unprocessed_rentals:
                        logger.info(f"Processing {len(unprocessed_rentals)} new rental properties")
                        await property_scraper.process_property_batch(
                            unprocessed_rentals,
                            "rental",
                            agent_info=agent_data
                        )
                    else:
                        logger.info("All rental properties already processed")
                
                # Filter and process resale properties
                if listings_data["resale"]["listings"]:
                    unprocessed_resales = await self.filter_unprocessed_urls(
                        listings_data["resale"]["listings"],
                        "resale"
                    )
                    if unprocessed_resales:
                        logger.info(f"Processing {len(unprocessed_resales)} new resale properties")
                        await property_scraper.process_property_batch(
                            unprocessed_resales,
                            "resale",
                            agent_info=agent_data
                        )
                    else:
                        logger.info("All resale properties already processed")

            async with self.lock:
                self.completed_agents.add(agent_url)
                self.in_progress.remove(agent_url)
            
            logger.info(f"Worker {worker.key[-6:]} completed agent: {agent_url}")
            
        except Exception as e:
            logger.error(f"Error processing agent {agent_url}: {e}")
        finally:
            worker.current_agent = None
            worker.is_busy = False

    async def process_property_type(
        self,
        property_scraper: PropertyDetailsScraper,
        urls: List[str],
        property_type: str,
        agent_data: Dict,
        agent_oid: str
    ):
        """Process properties of a specific type."""
        if not urls:
            return
            
        for i in range(0, len(urls), 50):
            batch = urls[i:i + 50]
            await property_scraper.process_property_batch(
                batch,
                property_type,
                agent_info=agent_data
            )

    async def initialize_workers(self, agent_tasks: List[Tuple[str, Dict]]) -> List[Tuple[ScrapflyWorker, str, Dict]]:
        """Initialize all workers in parallel."""
        async def init_worker(worker: ScrapflyWorker, agent_url: str, agent_data: Dict):
            await worker.initialize_session(agent_url)
            return (worker, agent_url, agent_data)

        # Create initialization tasks for all workers
        init_tasks = []
        for worker, (agent_url, agent_data) in zip(self.workers, agent_tasks):
            async with self.lock:
                if agent_url not in self.completed_agents and agent_url not in self.in_progress:
                    self.in_progress.add(agent_url)
                    init_tasks.append(init_worker(worker, agent_url, agent_data))

        # Initialize all workers in parallel
        if init_tasks:
            logger.info(f"Initializing {len(init_tasks)} workers in parallel")
            return await asyncio.gather(*init_tasks)
        return []

    async def process_agents_parallel(self, worker_assignments: List[Tuple[ScrapflyWorker, str, Dict]]):
        """Process agents in parallel across all workers."""
        # Create all tasks first
        tasks = []
        for worker, agent_url, agent_data in worker_assignments:
            # Check cache status first
            cache_status = await self.check_cache_status(agent_url, agent_data)
            
            if cache_status['needs_scraping']:
                # Initialize session before creating task
                await worker.initialize_session(agent_url)
            
            # Create task
            tasks.append(self.process_agent(worker, agent_url, agent_data))
        
        # Start all tasks simultaneously
        if tasks:
            logger.info(f"Starting parallel processing of {len(tasks)} agents simultaneously")
            await asyncio.gather(*tasks)

    async def assign_initial_tasks(self) -> None:
        """Assign and start initial tasks for all workers in parallel."""
        # Get all initial tasks first
        initial_assignments = []
        available_workers = self.workers.copy()
        
        while available_workers and not self.task_queue.empty():
            worker = available_workers.pop(0)
            agent_tuple = await self.task_queue.get()
            agent_url, agent_data = agent_tuple
            
            async with self.lock:
                if agent_url not in self.completed_agents and agent_url not in self.in_progress:
                    self.in_progress.add(agent_url)
                    initial_assignments.append((worker, agent_url, agent_data))

        if initial_assignments:
            # Start all workers simultaneously
            logger.info(f"Starting {len(initial_assignments)} workers simultaneously")
            await self.process_agents_parallel(initial_assignments)

    async def run(self):
        """Run the scraping process with all workers in parallel."""
        while True:
            # First, assign and process initial batch
            await self.assign_initial_tasks()
            
            # Check if we're done
            if self.task_queue.empty() and not self.in_progress:
                break
            
            # Get available workers and remaining tasks
            available_workers = [w for w in self.workers if not w.is_busy]
            if not available_workers or self.task_queue.empty():
                await asyncio.sleep(1)
                continue
            
            # Prepare next batch of tasks
            next_tasks = []
            for _ in available_workers:
                if self.task_queue.empty():
                    break
                agent_tuple = await self.task_queue.get()
                next_tasks.append(agent_tuple)
            
            if next_tasks:
                # Initialize and process next batch in parallel
                worker_assignments = await self.initialize_workers(next_tasks)
                await self.process_agents_parallel(worker_assignments)
        
        logger.info("All tasks completed")

    async def scrape_agent_listings(self, worker: ScrapflyWorker, agent_url: str) -> Dict:
        """Scrape both rental and resale listings for an agent."""
        # Create both tasks immediately
        rental_task = scrape_property_type(
            worker.client,
            agent_url,
            "alquiler",
            self.base_config,
            25
        )
        resale_task = scrape_property_type(
            worker.client,
            agent_url,
            "venta",
            self.base_config,
            25
        )
        
        # Start both tasks simultaneously
        tasks = [rental_task, resale_task]
        results = await asyncio.gather(*tasks)
        
        rental_result, resale_result = results
        return {
            "rental": {
                "listings": rental_result[0],
                "total_properties": rental_result[1]
            },
            "resale": {
                "listings": resale_result[0],
                "total_properties": resale_result[1]
            }
        }

    def load_agent_cache(self):
        """Load all agent cache data into memory at startup."""
        try:
            cache_dir = Path("output/cache/listings")
            for cache_file in cache_dir.glob("*_*_listings.json"):
                agent_oid = cache_file.stem.split('_')[0]
                property_type = cache_file.stem.split('_')[1]
                
                with open(cache_file, 'r') as f:
                    data = json.load(f)
                    if agent_oid not in self.agent_cache:
                        self.agent_cache[agent_oid] = {}
                    self.agent_cache[agent_oid][property_type] = data
                    
            logger.info(f"Loaded cache for {len(self.agent_cache)} agents")
        except Exception as e:
            logger.error(f"Error loading agent cache: {e}")

    async def get_next_task(self) -> Optional[Tuple[str, Dict]]:
        """Get next available task from queue."""
        try:
            return await self.task_queue.get()
        except asyncio.QueueEmpty:
            return None

    async def process_worker(self, worker: ScrapflyWorker):
        """Continuously process tasks for a worker."""
        while True:
            try:
                # Get next task with timeout
                task = await asyncio.wait_for(self.get_next_task(), timeout=1.0)
                if not task:
                    logger.info(f"No more tasks for worker {worker.key[-6:]}")
                    break

                agent_url, agent_data = task
                
                # Check if already completed
                if agent_url in self.completed_agents:
                    self.task_queue.task_done()
                    continue
                    
                # Process agent
                try:
                    await self.process_agent(worker, agent_url, agent_data)
                except Exception as e:
                    logger.error(f"Error processing agent {agent_url}: {e}")
                finally:
                    worker.is_busy = False
                    self.task_queue.task_done()

            except asyncio.TimeoutError:
                # No tasks available within timeout
                if self.task_queue.empty() and not self.in_progress:
                    logger.info(f"Worker {worker.key[-6:]} finishing - no more tasks")
                    break
                continue
            except Exception as e:
                logger.error(f"Error in worker {worker.key[-6:]}: {e}")
                continue

    async def run(self):
        """Run workers continuously."""
        try:
            # Start all workers
            worker_tasks = []
            for worker in self.workers:
                task = asyncio.create_task(
                    self.process_worker(worker),
                    name=f"Worker_{worker.key[-6:]}"
                )
                worker_tasks.append(task)
            
            # Wait for all workers to complete
            await asyncio.gather(*worker_tasks)
            logger.info("All tasks completed")
        except Exception as e:
            logger.error(f"Error in main run loop: {e}")
            raise

    async def process_agent(self, worker: ScrapflyWorker, agent_url: str, agent_data: Dict):
        """Process single agent with cache awareness."""
        try:
            agent_oid = agent_data.get('owner', {}).get('$oid')
            if not agent_oid:
                return

            # Check in-memory cache
            cached_data = self.agent_cache.get(agent_oid, {})
            needs_scraping = True
            listings_data = None

            if cached_data:
                # Check if all property URLs are processed
                rental_urls = cached_data.get('rental', {}).get('data', {}).get('listings', [])
                resale_urls = cached_data.get('resale', {}).get('data', {}).get('listings', [])
                
                unprocessed_rentals = await self.filter_unprocessed_urls(rental_urls, "rental")
                unprocessed_resales = await self.filter_unprocessed_urls(resale_urls, "resale")
                
                if not unprocessed_rentals and not unprocessed_resales:
                    logger.info(f"All properties already processed for agent {agent_oid}")
                    return
                
                listings_data = {
                    "rental": {"listings": unprocessed_rentals},
                    "resale": {"listings": unprocessed_resales}
                }
                needs_scraping = False

            if needs_scraping:
                # Scrape new data
                await worker.initialize_session(agent_url)
                listings_data = await self.scrape_agent_listings(worker, agent_url)
                
                # Update cache
                self.agent_cache[agent_oid] = listings_data
                await self.cache.cache_agent_listings(agent_oid, listings_data)

            # Process properties
            if listings_data:
                await self.process_properties(worker, listings_data, agent_data)

        except Exception as e:
            logger.error(f"Error processing agent {agent_url}: {e}")
        finally:
            worker.is_busy = False

    async def process_properties(self, worker: ScrapflyWorker, listings_data: Dict, agent_data: Dict):
        """Process both rental and resale properties."""
        # Initialize property details scraper with proper config
        base_config = self.base_config.copy()
        base_config["session_sticky_proxy"] = True
        
        property_scraper = PropertyDetailsScraper(
            worker.client,
            self.session_manager,
            base_config=base_config
        )
        
        # Process rental properties if they exist
        if listings_data["rental"]["listings"]:
            unprocessed_rentals = await self.filter_unprocessed_urls(
                listings_data["rental"]["listings"],
                "rental"
            )
            if unprocessed_rentals:
                logger.info(f"Processing {len(unprocessed_rentals)} new rental properties")
                await property_scraper.process_property_batch(
                    unprocessed_rentals,
                    "rental",
                    agent_info=agent_data
                )
            else:
                logger.info("All rental properties already processed")
        
        # Process resale properties if they exist
        if listings_data["resale"]["listings"]:
            unprocessed_resales = await self.filter_unprocessed_urls(
                listings_data["resale"]["listings"],
                "resale"
            )
            if unprocessed_resales:
                logger.info(f"Processing {len(unprocessed_resales)} new resale properties")
                await property_scraper.process_property_batch(
                    unprocessed_resales,
                    "resale",
                    agent_info=agent_data
                )
            else:
                logger.info("All resale properties already processed")

if __name__ == "__main__":
    logger.info("Starting agent listings scraper with multiple workers")
    
    # Initialize and run manager
    manager = AgentListingManager()
    asyncio.run(manager.load_agent_urls())
    asyncio.run(manager.run())
    
    logger.info("All agents processed successfully")
