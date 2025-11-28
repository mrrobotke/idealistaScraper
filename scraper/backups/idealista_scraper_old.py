import os
import json
import asyncio
import uuid
import backoff
import aiofiles
from scrapfly import ScrapeConfig, ScrapflyClient
import scrapfly.errors
from loguru import logger
import random
from urllib.parse import urlparse
from bs4 import BeautifulSoup
import re
import pickle
from datetime import datetime, timedelta, timezone
import motor.motor_asyncio
from bson import ObjectId
from modules.property_transformer import transform_property_data

# Initialize Scrapfly client
SCRAPFLY = ScrapflyClient(
    key=os.environ["SCRAPFLY_KEY"],
    max_concurrent=50  # Add concurrency limit
)

# Configure logging
logger.add("scraper.log", rotation="500 MB", level="INFO")

BASE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
    "accept": "*/*",
    "accept-language": "en-US,en;q=0.9",
    "content-type": "application/json",
    "sec-ch-ua": '"Google Chrome";v="129", "Not=A?Brand";v="8", "Chromium";v="129"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"macOS"',
}

BASE_CONFIG = {
    "country": "ES",
    "asp": True,
    "render_js": False,
    "proxy_pool": "public_datacenter_pool",
    "headers": BASE_HEADERS,
    "cache": False,  # Disable cache since we're using sessions
    "retry": True,  # Keep retry enabled
    "dns": True,
    "ssl": True,
    "auto_scroll": False,
    "debug": False
}

class SharedCookies:
    def __init__(self, scrapfly_client):
        self.scrapfly_client = scrapfly_client
        self.cookies = {}
        self.last_refresh = None
        self.lock = asyncio.Lock()
        self.refresh_interval = timedelta(hours=4)

    async def get_cookies(self):
        async with self.lock:
            if (self.cookies and self.last_refresh and 
                datetime.now(timezone.utc) - self.last_refresh < self.refresh_interval):
                return self.cookies
            await self.refresh_cookies()
            return self.cookies

    async def refresh_cookies(self):
        logger.info("Refreshing shared cookies")
        self.cookies = await fetch_cookies_scrapfly(self.scrapfly_client)
        self.last_refresh = datetime.now(timezone.utc)

    async def handle_error(self):
        logger.info("Handling error: refreshing cookies")
        await self.refresh_cookies()

shared_cookies = SharedCookies(SCRAPFLY)

async def fetch_cookies_scrapfly(scrapfly_client):
    for attempt in range(3):
        try:
            logger.info("Fetching cookies using Scrapfly")
            session_name = str(uuid.uuid4())
            target_url = 'https://www.idealista.com/'
            scrape_config = ScrapeConfig(url=target_url, **BASE_CONFIG, session=session_name)
            result = await scrapfly_client.async_scrape(scrape_config)
            if result.scrape_success:
                return {cookie['name']: cookie['value'] for cookie in result.context.get('session', {}).get('cookie_jar', [])}
        except Exception as e:
            if attempt == 2:
                raise
            await asyncio.sleep(2 ** attempt)
    return {}

@backoff.on_exception(
    backoff.expo,
    scrapfly.errors.ScrapflyError,
    max_tries=3,
    max_time=30,
    giveup=lambda e: isinstance(e, scrapfly.errors.ScrapflyRateLimitError)
)
async def fetch_page_content(url, referer_url, scrapfly_client, shared_cookies, method='GET', data=None, extra_headers=None):
    logger.info(f"Fetching page content: {url}")
    cookies = await shared_cookies.get_cookies()
    headers = BASE_HEADERS.copy()
    headers.update({
        "referer": referer_url,
    })
    if extra_headers:
        headers.update(extra_headers)
    
    property_id = url.split('/')[-2] if '/inmueble/' in url else 'listing'
    
    scrape_config = ScrapeConfig(
        url=url,
        method=method,
        headers=headers,
        cookies=cookies,
        **BASE_CONFIG,
        session=f"idealista_session_{property_id}",
        session_sticky_proxy=True
    )
    if data:
        scrape_config.body = data

    result = await scrapfly_client.async_scrape(scrape_config)
    if result.scrape_success:
        logger.info(f"Successfully fetched page content for {url}")
        return result.content
    else:
        logger.error(f"Failed to fetch page {url}, error: {result.error}")
        await shared_cookies.handle_error()
        return None

async def parse_listing_page(html_content):
    logger.info("Parsing listing page")
    """Parse the listing page and extract property data."""
    soup = BeautifulSoup(html_content, 'html.parser')
    articles = soup.find_all('article', class_='item')
    properties = []
    for article in articles:
        # Extract title
        title_tag = article.find('a', class_='item-link')
        title = title_tag.get('title', '').strip() if title_tag else ''
        
        # Extract price (only numeric value)
        price_tag = article.find('span', class_='item-price')
        price = ''
        if price_tag:
            price_text = price_tag.get_text(strip=True)
            # Remove non-digit characters and convert to integer
            try:
                price = int(re.sub(r'[^\d]', '', price_text))
            except ValueError:
                price = None
        
        # Extract developer website
        developer_website_tag = article.find('a', class_='icon-new-tab')
        developer_website = developer_website_tag.get('href', '') if developer_website_tag else ''
        
        # Extract property URL
        property_url_tag = article.find('a', class_='item-link')
        property_url = property_url_tag.get('href', '') if property_url_tag else ''
        if property_url:
            property_url = 'https://www.idealista.com' + property_url
        
        # Collect data
        property_data = {
            'title': title,
            'price': price,  # Now properly extracted as integer
            'developerWebsite': developer_website,
            'propertyUrl': property_url,
        }
        properties.append(property_data)
    logger.info(f"Found {len(properties)} properties on the page")
    return properties

def parse_property_page(html_content):
    """Parse individual property page content."""
    soup = BeautifulSoup(html_content, 'html.parser')
    data = {}

    # Extract location
    location_elem = soup.select_one('.main-info__title-minor')
    if location_elem:
        data['location'] = location_elem.get_text(strip=True)

    # Extract features with proper structure
    data['features'] = {}
    features_section = soup.find('div', class_='details-property')
    if features_section:
        # Find all feature blocks
        for feature_block in features_section.find_all('h2', class_='details-property-h2'):
            # Get the feature block label (e.g., "Basic features")
            label = feature_block.get_text(strip=True)
            # Get the features list that follows this header
            features_list = feature_block.find_next('div', class_='details-property_features')
            if features_list:
                features = [
                    "".join(feat.stripped_strings)
                    for feat in features_list.find_all('li')
                ]
                data['features'][label] = features

    # Also keep the basic_features field for backward compatibility
    if 'Basic features' in data['features']:
        data['basic_features'] = data['features']['Basic features']
    
    # Extract size from multiple sources
    size = None
    # Try to get size from main info
    main_info = soup.find('div', class_='main-info')
    if main_info:
        info_data = main_info.find('p', class_='info-data')
        if info_data:
            spans = info_data.find_all('span')
            for span in spans:
                text = span.get_text(strip=True)
                if 'm²' in text:
                    try:
                        size = float(re.search(r'(\d+(?:\.\d+)?)', text).group(1))
                        data['size'] = str(size)
                        break
                    except (AttributeError, ValueError):
                        pass
    
    # If size not found, try to get from basic features
    if not size:
        for feature in data['basic_features']:
            size_match = re.search(r'(\d+(?:\.\d+)?)\s*m²', feature)
            if size_match:
                try:
                    size = float(size_match.group(1))
                    data['size'] = str(size)
                    break
                except ValueError:
                    continue

    # Extract amenities
    amenities = []
    amenities_section = soup.find('div', class_='details-property-feature-two')
    if amenities_section:
        amenity_items = amenities_section.find_all('li')
        for item in amenity_items:
            amenity_text = item.get_text(strip=True)
            if amenity_text:
                amenities.append(amenity_text)
    data['amenities'] = amenities

    # Extract energy performance data
    energy_data = []
    energy_section = soup.find('div', class_='energy-performance-details')
    if energy_section:
        energy_items = energy_section.find_all('li')
        for item in energy_items:
            energy_text = item.get_text(strip=True)
            if energy_text:
                energy_data.append(energy_text)
    data['energy_performance'] = energy_data

    # Extract main info
    if main_info:
        info_data = main_info.find('p', class_='info-data')
        if info_data:
            spans = info_data.find_all('span')
            for span in spans:
                text = span.get_text(strip=True)
                if 'bed' in text.lower():
                    data['beds'] = text.replace('bed.', '').strip()
                elif 'floor' in text.lower():
                    data['floor'] = text.strip()
                elif 'Parking included' in text:
                    data['parking'] = True
                elif 'lift' in text.lower():
                    data['lift'] = 'with lift' in text.lower()
                else:
                    data.setdefault('additional_info', []).append(text.strip())

    # Extract description
    comment = soup.find('div', class_='comment')
    if comment:
        description_p = comment.find('p')
        if description_p:
            data['description'] = description_p.get_text(separator=' ', strip=True)

    # Keep your existing image extraction logic
    image_urls = extract_images_from_html(html_content)
    data['images'] = image_urls

    return data

def extract_images_from_html(html_content):
    """Extract and modify image URLs from HTML content."""
    soup = BeautifulSoup(html_content, 'html.parser')
    image_urls = []

    # Find all img tags
    # Find all image URLs in the HTML content
    image_urls = re.findall(r'https?://(?:[\w.-]+\.)?idealista\.com/[\w/.-]+(?:\.jpg|\.webp)', html_content)
    
    # Additional check for data-src attributes which might contain image URLs
    data_src_urls = re.findall(r'data-src="(https?://(?:[\w.-]+\.)?idealista\.com/[\w/.-]+(?:\.jpg|\.webp))"', html_content)
    image_urls.extend(data_src_urls)
    
    # Check for any other potential image URLs
    other_urls = re.findall(r'(https?://(?:[\w.-]+\.)?idealista\.com/[\w/.-]+(?:\.jpg|\.webp))', html_content)
    image_urls.extend(other_urls)
    
    # Remove duplicates
    image_urls = list(set(image_urls))

    # Modify the URLs to use 'WEB_DETAIL_TOP-XL-L' for all cases
    modified_urls = [
        re.sub(r'\/WEB_DETAIL.*?\/0\/', '/WEB_DETAIL_TOP-XL-L/0/', url)
        for url in image_urls
    ]

    # Clean the URLs
    cleaned_urls = []
    for url in modified_urls:
        clean_url = clean_image_url(url)
        if clean_url:
            cleaned_urls.append(clean_url)

    # Remove duplicates
    unique_urls = list(set(cleaned_urls))
    logger.info(f"Found {len(unique_urls)} unique image URLs")
    return unique_urls

def clean_image_url(url):
    # Find the position of '.jpg' or '.webp' in the string
    for ext in ['.jpg', '.webp']:
        idx = url.find(ext)
        if idx != -1:
            # Return the substring up to and including the extension
            return url[:idx + len(ext)]
    return None  # Return None if no valid image extension is found

async def fetch_agent_phone(office_id, referer_url):
    logger.info(f"Fetching agent phone number for office ID: {office_id}")
    url = f'https://www.idealista.com/en/ajax/offices/{office_id}/contact-phones'
    headers = BASE_HEADERS.copy()
    headers.update({
        "referer": referer_url,
        "x-requested-with": "XMLHttpRequest",
        "accept": "application/json, text/javascript, */*; q=0.01",
    })
    result = await fetch_page_content(
        url,
        referer_url,
        method='POST',
        extra_headers=headers
    )
    if result:
        try:
            data = json.loads(result)
            phone_number = data.get('phone1', {}).get('number')
            logger.info(f"Successfully fetched phone number: {phone_number}")
            return phone_number
        except json.JSONDecodeError:
            logger.error(f"Failed to parse JSON response for office ID {office_id}")
    else:
        logger.error(f"Failed to fetch agent phone number for office ID {office_id}")
    return None

async def get_office_id(agent_url, referer_url):
    logger.info(f"Extracting office ID from agent URL: {agent_url}")
    """Extract the office ID from the agent's page."""
    content = await fetch_page_content(agent_url, referer_url)
    if content:
        # Try to extract office ID from the HTML content
        match = re.search(r'"officeId"\s*:\s*"(\d+)"', content)
        if match:
            office_id = match.group(1)
            logger.info(f"Successfully extracted office ID: {office_id}")
            return office_id
        else:
            # Alternative method: look for data-office-id in HTML
            soup = BeautifulSoup(content, 'html.parser')
            office_element = soup.find(attrs={'data-office-id': True})
            if office_element:
                office_id = office_element['data-office-id']
                logger.info(f"Successfully extracted office ID: {office_id}")
                return office_id
    logger.warning(f"Failed to extract office ID from {agent_url}")
    return None

OUTPUT_DIR = os.path.join(os.path.dirname(__file__), 'output')
os.makedirs(OUTPUT_DIR, exist_ok=True)

def process_images(image_urls):
    """Process image URLs to get unique filenames preferring .webp format."""
    if not image_urls:
        return []
        
    # Extract filenames and create mapping
    filename_map = {}
    for url in image_urls:
        filename = url.split('/')[-1]  # Get filename with extension
        base_name = os.path.splitext(filename)[0]  # Get filename without extension
        ext = os.path.splitext(filename)[1].lower()  # Get extension
        
        # If we haven't seen this base filename before, or if we have a .webp version
        if base_name not in filename_map or ext == '.webp':
            filename_map[base_name] = filename
    
    # Get unique filenames, preferring .webp versions
    unique_filenames = list(filename_map.values())
    
    return unique_filenames

async def save_image_urls(image_urls, property_ref):
    """Save full image URLs to image_urls.jsonl."""
    output_file = os.path.join(OUTPUT_DIR, 'image_urls.jsonl')
    
    # Process images synchronously
    unique_filenames = process_images(image_urls)
    
    # Prepare data
    data = {
        'systemReference': property_ref,
        'urls': unique_filenames
    }
    
    # Write to file
    async with aiofiles.open(output_file, mode='a', encoding='utf-8') as file:
        await file.write(json.dumps(data, ensure_ascii=False) + '\n')

async def save_cleaned_data(data):
    """Save cleaned data to file only, check MongoDB for duplicates."""
    output_file = os.path.join(OUTPUT_DIR, 'rental_properties.jsonl')
    
    try:
        # Only check for duplicates in MongoDB
        existing_listing = await listings_collection.find_one(
            {"systemReference": data.get('systemReference')},
            {"_id": 1}
        )
        
        if existing_listing:
            logger.info(f"Skipping duplicate property: {data.get('systemReference')}")
            return
        
        # Get user details from MongoDB
        user_details = await get_user_details(data.get('agent_name'))
        
        if user_details:
            data['owner'] = {"$oid": user_details['user_id']}
            data['superAgent'] = {"$oid": user_details['user_id']}
            data['ownerDetails'].update({
                "email": user_details['email'],
                "phone": user_details['phone']
            })
        
        # Validate JSON before writing - explicitly specify UTF-8 encoding
        json_str = json.dumps(data, ensure_ascii=False, encoding=ENCODING)
        # Verify the JSON can be parsed back
        json.loads(json_str, encoding=ENCODING)
        
        async with aiofiles.open(output_file, mode='a', encoding=ENCODING) as file:
            await file.write(json_str + '\n')
            await file.flush()  # Force write to disk
        
        logger.info(f"Saved property data: {data.get('systemReference')}")
        
    except Exception as e:
        logger.error(f"Error saving cleaned data: {str(e)}")
        logger.error(f"Problematic data: {str(data)[:200]}...")  # Log first 200 chars

async def save_raw_data(data):
    """Save raw data to output/raw_listings.jsonl."""
    output_file = os.path.join(OUTPUT_DIR, 'raw_listings.jsonl')
    
    try:
        # Validate JSON before writing - explicitly specify UTF-8 encoding
        json_str = json.dumps(data, ensure_ascii=False, encoding=ENCODING)
        # Verify the JSON can be parsed back
        json.loads(json_str, encoding=ENCODING)
        
        async with aiofiles.open(output_file, mode='a', encoding=ENCODING) as file:
            await file.write(json_str + '\n')
            await file.flush()  # Force write to disk
            
    except Exception as e:
        logger.error(f"Error saving raw data: {str(e)}")
        logger.error(f"Problematic data: {str(data)[:200]}...")  # Log first 200 chars

async def save_progress(progress):
    """Save progress to output/rental_progress.pkl."""
    output_file = os.path.join(OUTPUT_DIR, 'rental_progress.pkl')
    with open(output_file, 'wb') as f:  # Binary mode doesn't need encoding
        pickle.dump(progress, f)

# Update MongoDB setup to only read from databases
MONGODB_URI = os.environ["MONGODB_URI"]
client = motor.motor_asyncio.AsyncIOMotorClient(MONGODB_URI)
users_db = client['pro-mls-user']
listings_db = client['pro-mls-listing']
users_collection = users_db['users']
listings_collection = listings_db['listings']

# Cache user details to reduce database queries
user_cache = {}

async def get_user_details(agency_name):
    """Fetch user details from cache or MongoDB."""
    if agency_name in user_cache:
        return user_cache[agency_name]
        
    try:
        user = await users_collection.find_one(
            {"agency.name": agency_name},
            projection={"_id": 1, "email": 1, "contact": 1}  # Only fetch needed fields
        )
        if user:
            user_details = {
                "user_id": str(user["_id"]),
                "email": user.get("email"),
                "phone": user.get("contact"),
            }
            user_cache[agency_name] = user_details
            return user_details
        return None
    except Exception as e:
        logger.error(f"Error fetching user details: {str(e)}")
        return None

def generate_object_id():
    """Generate a new ObjectId."""
    return str(ObjectId())

def get_utc_now():
    """Get current UTC time in ISO format."""
    return datetime.now(timezone.utc).isoformat()

async def load_existing_properties():
    """Load existing properties from both local files and MongoDB."""
    existing_properties = set()
    existing_system_refs = set()

    # Load from local file
    try:
        async with aiofiles.open(os.path.join(OUTPUT_DIR, 'rental_properties.jsonl'), mode='r', encoding='utf-8') as file:
            async for line in file:
                line = line.strip()  # Remove any whitespace
                if not line:  # Skip empty lines
                    continue
                try:
                    data = json.loads(line)
                    if 'propertyUrl' in data:
                        existing_properties.add(data['propertyUrl'])
                    if 'systemReference' in data:
                        existing_system_refs.add(data['systemReference'])
                except json.JSONDecodeError as e:
                    logger.error(f"Error parsing JSON line: {str(e)}")
                    continue  # Skip invalid JSON lines
    except FileNotFoundError:
        logger.info("rental_properties.jsonl not found. Starting with empty sets.")

    # Load from MongoDB (read-only)
    try:
        cursor = listings_collection.find(
            {},
            {"systemReference": 1, "_id": 0}
        )
        
        async for doc in cursor:
            if 'systemReference' in doc:
                existing_system_refs.add(doc['systemReference'])
        
        logger.info(f"Loaded {len(existing_system_refs)} system references from MongoDB")
    except Exception as e:
        logger.error(f"Error loading properties from MongoDB: {str(e)}")

    total_properties = len(existing_properties.union(existing_system_refs))
    logger.info(f"Loaded {len(existing_properties)} properties from file and "
                f"{len(existing_system_refs)} system references total. "
                f"Combined unique properties: {total_properties}")
    
    return existing_properties.union(existing_system_refs)

async def process_properties_batch(properties_batch, agent_data, scrapfly_client, shared_cookies):
    """Process a batch of properties with true concurrency at all stages."""
    if not properties_batch:
        return
        
    logger.info(f"Processing batch of {len(properties_batch)} properties concurrently")
    
    property_configs = []
    for prop in properties_batch:
        property_id = prop['propertyUrl'].split('/')[-2] if '/inmueble/' in prop['propertyUrl'] else 'listing'
        
        config = ScrapeConfig(
            url=prop['propertyUrl'],
            **BASE_CONFIG,
            session=f"idealista_session_{property_id}",
            session_sticky_proxy=True
        )
        property_configs.append(config)
    
    processed_properties = []
    property_tasks = []

    async for result in scrapfly_client.concurrent_scrape(property_configs):
        try:
            if isinstance(result, (scrapfly.errors.ScrapflySessionError, scrapfly.errors.ApiHttpClientError)):
                logger.error(f"Scrapfly error occurred: {str(result)}")
                continue
                
            if not result.scrape_success:
                logger.error(f"Failed to fetch property details: {result.context['url']}")
                continue
                
            property_data = next(
                (p for p in properties_batch if p['propertyUrl'] == result.context['url']),
                None
            )
            
            if not property_data:
                logger.error(f"Could not find property data for URL: {result.context['url']}")
                continue

            # Create processing task for this property
            async def process_single_property(prop_data, prop_result):
                try:
                    # Parse HTML content
                    property_details = parse_property_page(prop_result.content)
                    if not property_details:
                        return None

                    # Get agent phone
                    phone = None
                    if 'agent_url' in agent_data:
                        office_id = await get_office_id(agent_data['agent_url'], prop_data['propertyUrl'])
                        if office_id:
                            phone = await fetch_agent_phone(office_id, prop_data['propertyUrl'])

                    # Update property data with all details
                    prop_data.update(property_details)
                    prop_data['agent_phone'] = phone
                    prop_data['agent_name'] = agent_data.get('name')
                    
                    # Process images before transformation
                    if 'images' in prop_data:
                        processed_images = process_images(prop_data['images'])
                        prop_data['images'] = processed_images
                    
                    # Transform the data using the new module
                    transformed_data = transform_property_data(prop_data)
                    if not transformed_data:
                        return None

                    # Save both raw and transformed data
                    await asyncio.gather(
                        save_raw_data(prop_data),
                        save_cleaned_data(transformed_data)
                    )
                    
                    return transformed_data
                except Exception as e:
                    logger.error(f"Error processing property {prop_data.get('propertyUrl')}: {str(e)}")
                    return None

            # Add this property's processing task to the list
            property_tasks.append(
                process_single_property(property_data, result)
            )
            
        except Exception as e:
            logger.error(f"Error processing scrape result: {str(e)}")
            continue

    # Process all properties concurrently
    if property_tasks:
        results = await asyncio.gather(*property_tasks)
        processed_properties.extend([r for r in results if r is not None])
        
    logger.info(f"Successfully processed {len(processed_properties)} out of {len(properties_batch)} properties")
    return processed_properties

class ScrapflyClientManager:
    def __init__(self):
        self.api_keys = [
            os.environ[f"SCRAPFLY_KEY_{i}"] for i in range(1, 16)
        ]
        self.clients = []
        self.shared_cookies_map = {}
        self.current_client_index = 0
        self._initialize_clients()

    def _initialize_clients(self):
        """Initialize all Scrapfly clients with their configurations"""
        for api_key in self.api_keys:
            client = ScrapflyClient(
                key=api_key,
                max_concurrent=50,
                **{k: v for k, v in BASE_CONFIG.items() if k != 'headers'}
            )
            self.clients.append(client)
            self.shared_cookies_map[client] = SharedCookies(client)

    def get_next_client(self):
        """Get next client in round-robin fashion"""
        client = self.clients[self.current_client_index]
        self.current_client_index = (self.current_client_index + 1) % len(self.clients)
        return client, self.shared_cookies_map[client]

    def get_client_for_index(self, index):
        """Get specific client based on index"""
        client_index = index % len(self.clients)
        client = self.clients[client_index]
        return client, self.shared_cookies_map[client]

    async def close_all(self):
        """Close all clients properly"""
        for client in self.clients:
            client.close()

async def main():
    logger.info("Starting main process")
    
    # Initialize client manager
    client_manager = ScrapflyClientManager()
    
    # Load progress and existing properties
    progress = load_progress()
    existing_properties = await load_existing_properties()
    
    # Load agent data
    agent_data_list = await load_agent_data()
    
    progress_lock = asyncio.Lock()
    
    # Process agents concurrently
    agent_tasks = []
    for agent_index, agent_data in enumerate(agent_data_list):
        client, shared_cookies = client_manager.get_client_for_index(agent_index)
        
        agent_url = agent_data['url']
        page_number = progress.get(agent_url, 1)
        
        task = process_agent(
            agent_data=agent_data,
            page_number=page_number,
            scrapfly_client=client,
            shared_cookies=shared_cookies,
            progress=progress,
            progress_lock=progress_lock,
            existing_properties=existing_properties
        )
        agent_tasks.append(task)
    
    # Run all agent tasks concurrently
    try:
        await asyncio.gather(*agent_tasks)
    finally:
        # Ensure proper cleanup
        await client_manager.close_all()
        
    logger.info("All tasks completed")

# Add helper function to load agent data
async def load_agent_data():
    agent_data_list = []
    try:
        async with aiofiles.open('property_agents.jsonl', 'r') as agents_file:
            async for line in agents_file:
                if line.strip():
                    try:
                        agent_data = json.loads(line)
                        agent_data_list.append(agent_data)
                    except json.JSONDecodeError as e:
                        logger.error(f"Error parsing agent data: {str(e)}")
    except Exception as e:
        logger.error(f"Error loading agent data: {str(e)}")
    return agent_data_list

# Add helper function to load progress
def load_progress():
    progress_file = os.path.join(OUTPUT_DIR, 'rental_progress.pkl')
    if os.path.exists(progress_file):
        with open(progress_file, 'rb') as f:
            return pickle.load(f)
    return {}

if __name__ == "__main__":
    logger.info("Script started")
    asyncio.run(main())
    logger.info("Script finished")
