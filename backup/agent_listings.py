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

    async def load_agent_urls(self, file_path: str = "property_agents.jsonl") -> None:
        """Load agent URLs into the task queue."""
        try:
            with open(file_path, "r") as f:
                agents_data = [json.loads(line) for line in f]
                for agent in agents_data:
                    if agent["url"] not in self.completed_agents:
                        await self.task_queue.put(agent["url"])
            logger.info(f"Loaded {self.task_queue.qsize()} agent URLs into queue")
        except Exception as e:
            logger.error(f"Error loading agent URLs: {e}")
            raise

    async def save_results(self, result: Dict, agent_url: str) -> None:
        """Save results to shared files."""
        async with self.results_lock:
            # Save rental listings
            if result["rental"]["listings"]:
                with open("agent_rental_listings.jsonl", "a", encoding="utf-8") as f:
                    result["rental"]["agent_url"] = agent_url
                    f.write(json.dumps(result["rental"], ensure_ascii=False) + "\n")
            
            # Save resale listings
            if result["resale"]["listings"]:
                with open("agent_resale_listings.jsonl", "a", encoding="utf-8") as f:
                    result["resale"]["agent_url"] = agent_url
                    f.write(json.dumps(result["resale"], ensure_ascii=False) + "\n")

    async def process_agent(self, worker: ScrapflyWorker, agent_url: str) -> None:
        """Process a single agent's listings using a worker."""
        try:
            logger.info(f"Worker {worker.key[-6:]} starting agent: {agent_url}")
            worker.current_agent = agent_url
            worker.is_busy = True
            
            # Initialize worker session
            await worker.initialize_session(agent_url)
            
            # Use existing scrape_agent_listings function with the worker's client and session
            result = await scrape_agent_listings(
                target_url=agent_url,
                scrapfly_client=worker.client,
                session_id=worker.session_id
            )
            
            # Save results
            await self.save_results(result, agent_url)
            
            async with self.lock:
                self.completed_agents.add(agent_url)
                self.in_progress.remove(agent_url)
            
            logger.info(f"Worker {worker.key[-6:]} completed agent: {agent_url}")
        except Exception as e:
            logger.error(f"Error processing agent {agent_url}: {e}")
        finally:
            worker.current_agent = None
            worker.is_busy = False

    async def assign_initial_tasks(self) -> None:
        """Assign initial tasks to all workers simultaneously."""
        tasks = []
        for worker in self.workers:
            if not self.task_queue.empty():
                agent_url = await self.task_queue.get()
                async with self.lock:
                    if agent_url not in self.completed_agents and agent_url not in self.in_progress:
                        self.in_progress.add(agent_url)
                        tasks.append(self.process_agent(worker, agent_url))
        
        if tasks:
            await asyncio.gather(*tasks)

    async def run(self):
        """Run the scraping process with all workers."""
        # First, assign initial tasks to all workers
        await self.assign_initial_tasks()
        
        # Then continue processing remaining tasks
        while not self.task_queue.empty() or self.in_progress:
            # Find available workers
            available_workers = [w for w in self.workers if not w.is_busy]
            
            # Assign tasks to available workers
            tasks = []
            for worker in available_workers:
                if self.task_queue.empty():
                    break
                
                agent_url = await self.task_queue.get()
                async with self.lock:
                    if agent_url not in self.completed_agents and agent_url not in self.in_progress:
                        self.in_progress.add(agent_url)
                        tasks.append(self.process_agent(worker, agent_url))
            
            if tasks:
                await asyncio.gather(*tasks)
            else:
                await asyncio.sleep(1)  # Prevent CPU overload
        
        logger.info("All tasks completed")

# Modify scrape_agent_listings to only use session
async def scrape_agent_listings(
    target_url: str,
    scrapfly_client: ScrapflyClient,
    session_id: str
) -> Dict:
    """Scrape both rental and resale listings for an agent."""
    configs = load_configs()
    base_config = configs["BASE_CONFIG"]
    base_config["headers"] = configs["BASE_HEADERS"]
    base_config["session"] = session_id
    base_config["session_sticky_proxy"] = True  # Ensure sticky session is enabled

    base_url = re.sub(r'/(alquiler|venta)-viviendas/?$', '', target_url)
    logger.info(f"Starting scraping for agent: {base_url}")
    
    # Scrape both types concurrently
    rental_task = scrape_property_type(scrapfly_client, base_url, "alquiler", base_config, 25)
    resale_task = scrape_property_type(scrapfly_client, base_url, "venta", base_config, 25)
    
    (rental_urls, rental_count), (resale_urls, resale_count) = await asyncio.gather(
        rental_task,
        resale_task
    )
    
    return {
        "rental": {
            "total_properties": rental_count,
            "listings": rental_urls
        },
        "resale": {
            "total_properties": resale_count,
            "listings": resale_urls
        }
    }

if __name__ == "__main__":
    logger.info("Starting agent listings scraper with multiple workers")
    
    # Initialize and run manager
    manager = AgentListingManager()
    asyncio.run(manager.load_agent_urls())
    asyncio.run(manager.run())
    
    logger.info("All agents processed successfully")
