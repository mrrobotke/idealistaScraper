from typing import Dict, List, Optional, Tuple
import asyncio
import uuid
from scrapfly import ScrapflyClient, ScrapeConfig
from loguru import logger
from html_parser import clean_html_content, HTMLParser
from transform_properties import transform_to_mongodb_format
from geo_locator import parse_location_html, get_location_details
import json
import os
import aiofiles
import pickle
from datetime import datetime
import glob
from session_manager import SessionManager
from backoff import on_exception, expo

class PropertyDetailsScraper:
    """Handles scraping and processing of individual property details."""
    
    def __init__(self, scrapfly_client: ScrapflyClient, session_manager: SessionManager, base_config: Dict):
        """Initialize the scraper with a Scrapfly client and session."""
        self.client = scrapfly_client
        self.session_manager = session_manager
        self.base_config = base_config.copy()  # Make a copy of base config
        self.client_key = self.client.key[-6:]
        
        # Create necessary directories
        self.output_dir = "output"
        self.cache_dir = os.path.join("output", "cache")
        self.temp_dir = os.path.join("output", "temp")
        
        for directory in [self.output_dir, self.cache_dir, self.temp_dir]:
            os.makedirs(directory, exist_ok=True)
        
        # Progress tracking
        self.progress_file = os.path.join(self.cache_dir, f"progress_{self.client_key}.pkl")
        self.progress_lock = asyncio.Lock()
        self.progress = self.load_progress()
        
        # Add results lock for concurrent writes
        self.results_lock = asyncio.Lock()
        
        # Concurrency control for Scrapfly requests
        self.request_semaphore = asyncio.Semaphore(50)  # Scrapfly limit
        
        logger.info(f"Initialized PropertyDetailsScraper with client {self.client_key} and concurrency limit 50")
        
        # Initialize HTML parser after PropertyDetailsScraper setup
        self.html_parser = HTMLParser()  # No concurrency limit for HTML parsing
        logger.info("Initialized HTML parser with no concurrency limit")

        # Add image URLs tracking
        self.image_urls_file = os.path.join(self.output_dir, "image_urls.jsonl")
        self.image_urls_lock = asyncio.Lock()

    def load_progress(self) -> Dict:
        """Load progress from pickle file."""
        try:
            if os.path.exists(self.progress_file):
                with open(self.progress_file, 'rb') as f:
                    return pickle.load(f)
        except Exception as e:
            logger.error(f"Error loading progress: {e}")
        return {
            'fetched_urls': set(),
            'processed_urls': set(),
            'failed_urls': set()
        }

    async def save_progress(self):
        """Save progress to pickle file."""
        async with self.progress_lock:
            try:
                with open(self.progress_file, 'wb') as f:
                    pickle.dump(self.progress, f)
            except Exception as e:
                logger.error(f"Error saving progress: {e}")

    async def cache_content(self, url: str, content: str):
        """Cache fetched content."""
        cache_file = os.path.join(self.cache_dir, f"{uuid.uuid4()}.html")
        async with aiofiles.open(cache_file, 'w', encoding='utf-8') as f:
            await f.write(json.dumps({
                'url': url,
                'content': content,
                'timestamp': datetime.now().isoformat()
            }))
        return cache_file

    async def process_property_batch(
        self,
        property_urls: List[str],
        property_type: str,
        agent_info: Optional[Dict] = None
    ) -> None:
        """Process a batch of property URLs concurrently."""
        logger.info(f"Starting batch processing of {len(property_urls)} {property_type} properties")
        
        # Get a session for this property type
        logger.debug(f"Requesting session for worker {self.client_key} - {property_type}")
        session_id = await self.session_manager.get_session(
            worker_key=self.client.key[-6:],
            client_key=self.client.key,
            property_type=property_type
        )
        logger.info(f"Got session {session_id} for {property_type} properties")
        
        try:
            # Filter out already processed URLs
            new_urls = [
                url for url in property_urls 
                if url not in self.progress['processed_urls']
            ]
            
            logger.info(f"Found {len(new_urls)} new URLs to process out of {len(property_urls)} total")
            
            if not new_urls:
                logger.info("All URLs in batch already processed")
                return

            # Fetch all contents first
            logger.info(f"Starting content fetch for {len(new_urls)} URLs")
            fetch_tasks = []
            cached_count = 0
            for url in new_urls:
                if url in self.progress['fetched_urls']:
                    content = await self.get_cached_content(url)
                    if content:
                        fetch_tasks.append((url, content))
                        cached_count += 1
                        continue
                
                fetch_tasks.append(self.fetch_property_content(url))
            
            logger.info(f"Using {cached_count} cached contents, fetching {len(new_urls) - cached_count} new")
            
            # Process contents concurrently
            logger.info("Gathering all fetch tasks")
            contents = await asyncio.gather(*fetch_tasks)
            logger.info(f"Received {len(contents)} contents")
            
            # Clean and transform concurrently
            process_tasks = []
            for url, content in contents:
                if content:
                    process_tasks.append(self.process_single_property(url, content, property_type, agent_info))
                else:
                    logger.warning(f"No content received for {url}")
            
            logger.info(f"Processing {len(process_tasks)} properties")
            await asyncio.gather(*process_tasks)
            await self.save_progress()
            logger.info(f"Completed batch processing for {property_type}")
            
        except Exception as e:
            logger.error(f"Error in batch processing: {str(e)}")
            logger.exception("Full traceback:")
        finally:
            # Release the session when done
            logger.info(f"Releasing session {session_id}")
            await self.session_manager.release_session(session_id)

    async def process_single_property(
        self,
        url: str,
        content: str,
        property_type: str,
        agent_info: Optional[Dict] = None
    ) -> None:
        """Process a single property content."""
        try:
            if url in self.progress['processed_urls']:
                logger.info(f"Already processed: {url}")
                return

            logger.info(f"Starting processing for {url}")
            
            # Clean HTML content concurrently
            logger.debug(f"Cleaning HTML content for {url}")
            cleaned_data = await self.html_parser.clean_html_content(content)
            if not cleaned_data:
                raise ValueError("Failed to clean content")

            # Transform data
            logger.debug(f"Transforming data for {url}")
            transformed_data = transform_to_mongodb_format(
                cleaned_data,
                agent_info,
                cleaned_data.get('advertiser_name'),
                cleaned_data.get('development_name')
            )

            if transformed_data:
                # Save property data
                await self.save_property_data(transformed_data, property_type)
                
                # Save image URLs separately
                if 'image_urls' in cleaned_data:
                    transformed_data['image_urls'] = cleaned_data['image_urls']
                    await self.save_image_urls(transformed_data, property_type)

                # Mark as processed
                self.progress['processed_urls'].add(url)
                logger.info(f"Successfully processed {property_type} property: {url}")
            else:
                raise ValueError("Failed to transform data")

        except Exception as e:
            logger.error(f"Error processing {url}: {e}")
            self.progress['failed_urls'].add(url)
            await self.save_progress()

    async def get_cached_content(self, url: str) -> Optional[str]:
        """Retrieve cached content for a URL."""
        cache_pattern = os.path.join(self.cache_dir, "*.html")
        for cache_file in glob.glob(cache_pattern):
            try:
                async with aiofiles.open(cache_file, 'r', encoding='utf-8') as f:
                    data = json.loads(await f.read())
                    if data['url'] == url:
                        return data['content']
            except Exception:
                continue
        return None

    @on_exception(expo, 
                 exception=(Exception),  # Catch all exceptions to check status code
                 max_tries=5,
                 giveup=lambda e: not (
                     isinstance(e, Exception) and 
                     getattr(e, 'status_code', None) == 429
                 ))
    async def fetch_property_content(self, url: str) -> Tuple[str, Optional[str]]:
        """Fetch property content using Scrapfly with backoff retry."""
        async with self.request_semaphore:
            logger.info(f"Fetching content for {url}")
            try:
                config = self.base_config.copy()
                config["session"] = str(uuid.uuid4())
                
                scrape_config = ScrapeConfig(
                    url=url,
                    **config
                )
                
                result = await self.client.async_scrape(scrape_config)
                
                if result.scrape_success:
                    return url, result.content
                else:
                    if result.status_code == 429:
                        logger.warning(f"Rate limit hit for {url}, backing off...")
                        raise Exception("Rate limit", status_code=429)
                    logger.error(f"Failed to fetch {url}: {result.status_code}")
                    return url, None
                    
            except Exception as e:
                logger.error(f"Error fetching {url}: {str(e)}")
                return url, None

    async def save_property_data(self, transformed_data: Dict, property_type: str) -> bool:
        """Save property data atomically with validation."""
        try:
            # First validate that we have a complete JSON object
            if not transformed_data or not isinstance(transformed_data, dict):
                logger.error("Invalid property data - not a complete dictionary")
                return False

            # Ensure required fields are present
            required_fields = ['_id', 'systemReference', 'owner']
            missing_fields = [field for field in required_fields if field not in transformed_data]
            if missing_fields:
                logger.error(f"Missing required fields: {missing_fields}")
                return False

            # Create temporary file for atomic write
            output_file = f"output/propli_{property_type}_properties.jsonl"
            temp_file = f"{output_file}.tmp"

            # Write to temporary file first
            try:
                async with aiofiles.open(temp_file, "w", encoding="utf-8") as f:
                    json_line = json.dumps(transformed_data, ensure_ascii=False)
                    await f.write(json_line + "\n")
            except Exception as e:
                logger.error(f"Error writing to temp file: {e}")
                return False

            # Atomically append to main file
            try:
                async with aiofiles.open(output_file, "a", encoding="utf-8") as f:
                    async with self.results_lock:  # Use lock for concurrent writes
                        json_line = json.dumps(transformed_data, ensure_ascii=False)
                        await f.write(json_line + "\n")
                        await f.flush()  # Ensure data is written to disk
                logger.info(f"Successfully saved property data to {output_file}")
                return True
            except Exception as e:
                logger.error(f"Error appending to main file: {e}")
                return False

        except Exception as e:
            logger.error(f"Error in save_property_data: {e}")
            return False

    async def save_image_urls(self, property_data: Dict, property_type: str) -> None:
        """Save image URLs with property information."""
        try:
            if 'image_urls' not in property_data:
                return

            image_data = {
                'property_id': property_data.get('systemReference'),
                'property_type': property_type,
                'agent_id': property_data.get('owner', {}).get('$oid'),
                'image_urls': property_data.get('image_urls', []),
                'timestamp': datetime.now().isoformat()
            }

            async with self.image_urls_lock:
                async with aiofiles.open(self.image_urls_file, 'a', encoding='utf-8') as f:
                    await f.write(json.dumps(image_data, ensure_ascii=False) + '\n')
                    logger.info(f"Saved {len(image_data['image_urls'])} image URLs for property {image_data['property_id']}")

        except Exception as e:
            logger.error(f"Error saving image URLs: {e}")