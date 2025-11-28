import os
from dotenv import load_dotenv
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
from pathlib import Path
from typing import Dict, Optional

# Load environment variables from .env file
load_dotenv()

# Configure logging with debug level
logger.add("scraper.log", rotation="500 MB", level="DEBUG")

BASE_HEADERS = {
    "accept": "*/*",
    "content-type": "text/html; charset=UTF-8",
    "sec-ch-ua": "\"Chromium\";v=\"130\", \"Google Chrome\";v=\"130\", \"Not?A_Brand\";v=\"99\"",
    "sec-ch-ua-arch": "arm",
    "sec-ch-ua-platform": "macOS",
    "sec-fetch-site": "same-origin",
    "sec-ch-device-memory": "8",
    "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "accept-ranges": "bytes",
    "cache-control": "no-cache, no-store, must-revalidate, private, max-age=0"
}

BASE_CONFIG = {
    "country": "ES",
    "session_sticky_proxy": True,
    "asp": True,
    "render_js": False,
    "proxy_pool": "public_datacenter_pool",
    "headers": BASE_HEADERS,
    "cache": False,
    "retry": True,  # Ensure retry is enabled
    "dns": True,
    "ssl": True,
    "auto_scroll": False,
    "debug": False
}

class SharedCookies:
    def __init__(self):
        # Store cookies per client
        self.cookies_by_client = {}
        self.last_refresh_by_client = {}
        # Each client gets its own lock for independent cookie management
        self.locks = {}
        self.refresh_interval = timedelta(hours=4)
        logger.info("Initialized SharedCookies manager")

    async def get_lock(self, client_key):
        """Get or create a lock for a specific client"""
        if client_key not in self.locks:
            self.locks[client_key] = asyncio.Lock()
        return self.locks[client_key]

    async def get_cookies(self, scrapfly_client: ScrapflyClient):
        """Get cookies for a specific client, refreshing only if needed for that client"""
        client_key = scrapfly_client.key[-4:]
        lock = await self.get_lock(client_key)
        
        async with lock:
            logger.debug(f"Checking cookies for client {client_key}")
            
            # Check if this specific client needs a refresh
            needs_refresh = True
            if client_key in self.cookies_by_client:
                last_refresh = self.last_refresh_by_client.get(client_key)
                if last_refresh:
                    age = datetime.now(timezone.utc) - last_refresh
                    logger.debug(f"Cookie age for client {client_key}: {age.total_seconds()}s")
                    
                    if age < self.refresh_interval:
                        needs_refresh = False
                        logger.debug(f"Using cached cookies for client {client_key}")
                    else:
                        logger.debug(f"Cookies expired for client {client_key}, refreshing...")
            else:
                logger.debug(f"No cookies found for client {client_key}, fetching new ones...")
            
            # Only refresh cookies for this specific client if needed
            if needs_refresh:
                await self.refresh_cookies_for_client(scrapfly_client)
            
            return self.cookies_by_client[client_key]

    async def refresh_cookies_for_client(self, scrapfly_client: ScrapflyClient):
        """Refresh cookies for a specific client only"""
        client_key = scrapfly_client.key[-4:]
        logger.info(f"Starting cookie refresh for client {client_key}")
        start_time = datetime.now()
        
        try:
            cookies = await fetch_cookies_scrapfly(scrapfly_client)
            
            # Update cookies only for this client
            self.cookies_by_client[client_key] = cookies
            self.last_refresh_by_client[client_key] = datetime.now(timezone.utc)
            
            duration = (datetime.now() - start_time).total_seconds()
            logger.info(f"Completed cookie refresh for client {client_key} in {duration}s")
        except Exception as e:
            logger.error(f"Failed to refresh cookies for client {client_key}: {str(e)}")
            # If this client had previous cookies, keep using them
            if client_key not in self.cookies_by_client:
                self.cookies_by_client[client_key] = {}
            raise

    async def handle_error(self, scrapfly_client: ScrapflyClient):
        """Handle error for a specific client by refreshing only its cookies"""
        client_key = scrapfly_client.key[-4:]
        logger.info(f"Handling error: refreshing cookies for client {client_key}")
        await self.refresh_cookies_for_client(scrapfly_client)

    def get_client_cookie_status(self, scrapfly_client: ScrapflyClient):
        """Get cookie status for a specific client"""
        client_key = scrapfly_client.key[-4:]
        has_cookies = client_key in self.cookies_by_client
        last_refresh = self.last_refresh_by_client.get(client_key)
        age = None
        if last_refresh:
            age = datetime.now(timezone.utc) - last_refresh
        
        return {
            'has_cookies': has_cookies,
            'last_refresh': last_refresh,
            'age': age.total_seconds() if age else None,
            'cookie_count': len(self.cookies_by_client.get(client_key, {}))
        }

shared_cookies = SharedCookies()

async def fetch_cookies_scrapfly(scrapfly_client: ScrapflyClient):
    client_key = scrapfly_client.key[-4:]
    for attempt in range(3):
        try:
            logger.debug(f"Attempt {attempt + 1}/3 to fetch cookies with client {client_key}")
            # Generate unique session name for this client
            session_name = f"cookie_session_{client_key}_{str(uuid.uuid4())}"
            target_url = 'https://www.idealista.com/'
            
            logger.debug(f"Using session name: {session_name}")
            scrape_config = ScrapeConfig(
                url=target_url,
                session=session_name,
                session_sticky_proxy=True,
                **BASE_CONFIG
            )
            
            logger.info(f"Sending cookie fetch request to Scrapfly - Client: {client_key}")
            result = await scrapfly_client.async_scrape(scrape_config)
            
            if result.scrape_success:
                cookies = {cookie['name']: cookie['value'] for cookie in result.context.get('session', {}).get('cookie_jar', [])}
                logger.info(f"Successfully fetched  cookies with client {client_key}")
                return cookies
            else:
                logger.error(f"Cookie fetch failed for client {client_key} - Status: {result.status_code}, Error: {result.error}")
        except Exception as e:
            logger.error(f"Error during cookie fetch attempt {attempt + 1} for client {client_key}: {str(e)}")
            if attempt == 2:
                raise
            wait_time = 2 ** attempt
            logger.info(f"Waiting {wait_time}s before next cookie fetch attempt for client {client_key}")
            await asyncio.sleep(wait_time)
    return {}

MALFORMED_LOG = Path("malformed.log")

@backoff.on_exception(
    backoff.expo,
    scrapfly.errors.ScrapflyError,
    max_tries=3,
    max_time=30,
    giveup=lambda e: isinstance(e, (
        scrapfly.errors.TooManyRequest,
        scrapfly.errors.ScrapflySessionError,
        scrapfly.errors.ScrapflyAspError
    ))
)
async def fetch_page_content(url, referer_url, scrapfly_client):
    """Fetch page content using the working approach from demo.py."""
    try:
        headers = BASE_HEADERS.copy()
        headers['referer'] = referer_url
        
        # Get shared cookies for this client
        cookies = await shared_cookies.get_cookies(scrapfly_client)
        headers['cookie'] = '; '.join(f'{k}={v}' for k, v in cookies.items())
        
        config = {
            **BASE_CONFIG,
            'headers': headers,
            'session': str(uuid.uuid4()),
            'session_sticky_proxy': True
        }
        
        scrape_config = ScrapeConfig(
            url=url,
            **config
        )
        
        result = await scrapfly_client.async_scrape(scrape_config)
        
        if result.scrape_success:
            return result.content
            
        logger.error(f"Failed to fetch page {url}: Status {result.status_code}, Error: {result.error}")
        return None
        
    except Exception as e:
        logger.error(f"Error fetching page {url}: {str(e)}")
        # Re-raise the exception for backoff to handle
        raise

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
        for feature in data.get('basic_features', []):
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

async def fetch_agent_phone(office_id, referer_url, scrapfly_client):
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
        scrapfly_client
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

async def get_office_id(agent_url, referer_url, scrapfly_client):
    logger.info(f"Extracting office ID from agent URL: {agent_url}")
    """Extract the office ID from the agent's page."""
    content = await fetch_page_content(agent_url, referer_url, scrapfly_client)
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

def transform_property_data(property_data, agent_info=None):
    """Transform property data to match required schema.
    
    Args:
        property_data (dict): Raw property data from scraping
        agent_info (dict): Agent information from property_agents.jsonl
    """
    try:
        # Extract property ID from URL
        property_id = re.search(r'/inmueble/(\d+)/', property_data['propertyUrl'])
        system_reference = f"P{property_id.group(1)}" if property_id else None
        
        # Split location into municipality and province
        location_parts = property_data.get('location', '').split(',', 1)
        municipality = location_parts[0].strip() if location_parts else None
        province = location_parts[1].strip() if len(location_parts) > 1 else None
        
        # Get agent details from URL using existing AgentData manager
        agent_details = agent_data_manager.get_agent_details(property_data['propertyUrl'])
        
        # Merge agent details from both sources (preserve existing and add from agent_data_manager)
        owner_oid = None
        super_agent_oid = None
        agent_name = None
        agent_email = None
        agent_phone = None

        # First try to get from passed agent_info
        if agent_info:
            owner_oid = agent_info.get('owner', {}).get('$oid')
            super_agent_oid = agent_info.get('superAgent', {}).get('$oid')
            agent_name = agent_info.get('firstName')
            agent_email = agent_info.get('email')
            agent_phone = agent_info.get('phone')

        # Then try to get from agent_data_manager if values are still None
        if agent_details:
            owner_oid = owner_oid or agent_details.get('owner_oid')
            super_agent_oid = super_agent_oid or agent_details.get('super_agent_oid')
            agent_name = agent_name or agent_details.get('firstName')
            agent_email = agent_email or agent_details.get('email')
            agent_phone = agent_phone or agent_details.get('phone')

        # Process basic features
        basic_features = property_data.get('basic_features', [])
        additional_features = []
        orientation = []
        built_area = None
        util_area = None
        unit_plot_size = None
        completed_year = None
        beds_included = set()  # Using set to avoid duplicates
        baths = None  # Add bathroom counter
        
        # Process features for various data points
        for feature in basic_features:
            # Extract bathrooms
            baths_match = re.search(r'(\d+)\s*bathrooms?', feature)
            if baths_match:
                baths = int(baths_match.group(1))
                
            # Extract orientation
            if 'orientation' in feature.lower():
                orientation_match = re.search(r'orientation\s+([\w\s]+)', feature, re.IGNORECASE)
                if orientation_match:
                    orientation.append(orientation_match.group(1).strip())
                continue
                
            # Extract built and floor areas
            built_match = re.search(r'(\d+(?:\.\d+)?)\s*m²\s*built', feature)
            util_match = re.search(r'(\d+(?:\.\d+)?)\s*m²\s*floor area', feature)
            plot_match = re.search(r'Land plot of (\d+(?:\.\d+)?)\s*m²', feature)
            
            if built_match:
                built_area = float(built_match.group(1))
            elif util_match:
                util_area = float(util_match.group(1))
            elif plot_match:
                unit_plot_size = float(plot_match.group(1))
            
            # Extract completed year
            year_match = re.search(r'Built in (\d{4})', feature)
            if year_match:
                completed_year = int(year_match.group(1))
            
            # Extract additional bedrooms
            beds_match = re.search(r'(\d+)\s*bedrooms?', feature)
            if beds_match:
                beds_included.add(beds_match.group(1))
            
            # Add to additional features if no special handling
            additional_features.append(feature)

        # Generate UUIDs
        main_id = str(uuid.uuid4())  # For the main document
        owner_details_id = str(uuid.uuid4())  # For ownerDetails

        # Modify image handling to only store filenames
        image_filenames = []
        if 'images' in property_data and property_data['images']:
            image_filenames = [url.split('/')[-1] for url in property_data['images']]

        # Create the transformed data structure with all fields
        transformed_data = {
            "_id": main_id,
            "owner": owner_oid,
            "superAgent": super_agent_oid,
            "isAmbassador": False,
            "systemReference": system_reference,
            "type": ["long-term-rent"],
            "privacyStatus": "exportable",
            "isFeatured": False,
            "country": "Spain",
            "province": province,
            "municipality": municipality,
            "urbanisation": None,
            "address": property_data.get('location'),
            "propertySubType": [],
            "floors": 0,
            "completedYear": completed_year,
            "notes": None,
            "description": property_data.get('description'),
            "setting": property_data.get('setting', []),
            "orientation": orientation,
            "views": property_data.get('views', []),
            "pool": property_data.get('pool', []),
            "climateControl": property_data.get('climateControl', []),
            "condition": property_data.get('condition', []),
            "furniture": [],
            "garden": property_data.get('garden', []),
            "security": [],
            "parking": property_data.get('parking', []),
            "additionalFeatures": additional_features,
            "openHouse": False,
            "images": image_filenames,  # Now storing only filenames
            "videos": [],
            "videoUrls": [],
            "floorPlanImages": [],
            "masterPlan": [],
            "brochure": [],
            "qualitySpecifications": [],
            "virtualTour": None,
            "priceList": None,
            "others": None,
            "cadastralReference": None,
            "cadastralAddress": None,
            "physicalAddress": None,
            "ownerDetails": {
                "_id": owner_details_id,
                "name": agent_name,
                "email": agent_email,
                "phone": agent_phone,
                "createdAt": get_utc_now(),
                "updatedAt": get_utc_now()
            },
            "viewingContactDetails": None,
            "keyReference": None,
            "status": "active",
            "totalUnits": None,
            "unitsAvailable": 0,
            "bedsIncluded": sorted(list(beds_included)),
            "startingPriceHistory": [],
            "salesOpeningHours": [],
            "reviews": [],
            "ratingsAverage": 0,
            "ratingsQuantity": 0,
            "soldPrice": 0,
            "rentedPrice": 0,
            "reports": [],
            "isReviewed": False,
            "sortedImages": image_filenames,  # Also update sortedImages to use filenames
            "qualityScore": -1000,
            "propertyUrl": property_data.get('propertyUrl'),
            "constructionStatus": "completed",
            "propertyType": property_data.get('propertyType', 'apartment'),
            "startingPrice": property_data.get('price'),
            "pricing": {
                "price": property_data.get('price')
            },
            "units": [{
                "beds": property_data.get('beds'),
                "baths": baths,
                "builtArea": built_area,
                "utilArea": util_area,
                "unitPlotSize": unit_plot_size
            }] if property_data.get('beds') is not None else []
        }

        # Add agent name to the transformed data
        transformed_data['agent_name'] = property_data.get('agent_name')

        return transformed_data
    except Exception as e:
        logger.error(f"Error transforming property data: {str(e)}")
        return None

class DuplicateTracker:
    def __init__(self):
        self.seen_refs = set()
        self.lock = asyncio.Lock()
        
    async def load_existing_refs(self):
        """Load existing systemReferences from local file."""
        # Load from local file
        output_file = os.path.join(OUTPUT_DIR, 'rental_properties.jsonl')
        try:
            async with aiofiles.open(output_file, 'r', encoding='utf-8') as file:
                async for line in file:
                    try:
                        data = json.loads(line)
                        if data.get('systemReference'):
                            self.seen_refs.add(data['systemReference'])
                    except json.JSONDecodeError:
                        continue
        except FileNotFoundError:
            pass
            
        logger.info(f"Loaded {len(self.seen_refs)} existing systemReferences")
        
    async def is_duplicate(self, system_ref: str) -> bool:
        """Check if systemReference is a duplicate."""
        async with self.lock:
            return system_ref in self.seen_refs
            
    async def add_ref(self, system_ref: str):
        """Add a new systemReference to tracking."""
        async with self.lock:
            self.seen_refs.add(system_ref)

# Initialize the tracker at the module level
duplicate_tracker = DuplicateTracker()

# Update save_cleaned_data to use the tracker
async def save_cleaned_data(data):
    """Save cleaned data to file only if not duplicate."""
    output_file = os.path.join(OUTPUT_DIR, 'rental_properties.jsonl')
    
    try:
        system_ref = data.get('systemReference')
        if not system_ref:
            logger.warning("Property data missing systemReference, skipping")
            return
            
        # Check for duplicate
        if await duplicate_tracker.is_duplicate(system_ref):
            logger.info(f"Skipping duplicate property: {system_ref}")
            return
            
        # Save data and track the reference
        json_str = json.dumps(data, ensure_ascii=False) + '\n'
        async with aiofiles.open(output_file, mode='a', encoding='utf-8') as file:
            await file.write(json_str)
            await file.flush()
            
        await duplicate_tracker.add_ref(system_ref)
        logger.info(f"Saved new property data: {system_ref}")
        
    except Exception as e:
        logger.error(f"Error saving cleaned data: {str(e)}")
        logger.error(f"Problematic data: {str(data)[:200]}...")

async def save_raw_data(data):
    """Save raw data to output/raw_listings.jsonl."""
    output_file = os.path.join(OUTPUT_DIR, 'raw_listings.jsonl')
    
    try:
        # Convert data to JSON string without encoding parameter in dumps
        json_str = json.dumps(data, ensure_ascii=False) + '\n'
        
        # Write with UTF-8 encoding in aiofiles.open
        async with aiofiles.open(output_file, mode='a', encoding='utf-8') as file:
            await file.write(json_str)
            await file.flush()  # Ensure data is written to disk
            
    except Exception as e:
        logger.error(f"Error saving raw data: {str(e)}")
        logger.error(f"Problematic data: {str(data)[:200]}...")  # Log first 200 chars

class Progress:
    def __init__(self, output_dir):
        self.output_dir = output_dir
        self.progress_file = os.path.join(output_dir, 'rental_progress.pkl')
        self.lock = asyncio.Lock()
        self.data = self.load_progress()

    def load_progress(self):
        """Load progress data from pickle file."""
        try:
            with open(self.progress_file, 'rb') as f:
                return pickle.load(f)
        except FileNotFoundError:
            return {
                'processed_urls': set(),  # URLs that were processed (success or failure)
                'failed_urls': set(),     # URLs that failed to process
                'client_progress': {},    # Progress per Scrapfly client
                'last_page': {},          # Last processed page per agent
            }

    async def mark_url_processed(self, url: str, success: bool, client_key: str):
        """Mark a URL as processed and update client progress."""
        async with self.lock:
            self.data['processed_urls'].add(url)
            if not success:
                self.data['failed_urls'].add(url)
            
            # Update client progress
            if client_key not in self.data['client_progress']:
                self.data['client_progress'][client_key] = {
                    'processed_count': 0,
                    'failed_count': 0,
                    'last_processed_url': None
                }
            
            self.data['client_progress'][client_key]['processed_count'] += 1
            if not success:
                self.data['client_progress'][client_key]['failed_count'] += 1
            self.data['client_progress'][client_key]['last_processed_url'] = url
            
            await self.save()

    def was_processed(self, url: str) -> bool:
        """Check if a URL was already processed."""
        return url in self.data['processed_urls']

    def get_failed_urls(self) -> set:
        """Get set of URLs that failed processing."""
        return self.data['failed_urls'].copy()

    async def save(self):
        async with self.lock:
            with open(self.progress_file, 'wb') as f:
                pickle.dump(self.data, f)

    async def update_agent_progress(self, agent_url: str, page_number: int):
        async with self.lock:
            self.data[agent_url] = page_number
            await self.save()

    def get_agent_progress(self, agent_url: str) -> int:
        return self.data.get(agent_url, 1)

    def get_client_progress(self, client_key: str) -> dict:
        """Get progress status for a specific client."""
        return self.data['client_progress'].get(client_key, {
            'processed_count': 0,
            'failed_count': 0,
            'last_processed_url': None
        })

    def get_total_progress(self) -> dict:
        """Get overall progress statistics."""
        return {
            'total_processed': len(self.data['processed_urls']),
            'total_failed': len(self.data['failed_urls']),
            'clients': self.data['client_progress']
        }

def generate_object_id():
    """Generate a new UUID."""
    return str(uuid.uuid4())

def get_utc_now():
    """Get current UTC time in ISO format."""
    return datetime.now(timezone.utc).isoformat()

class ImageUrlSaver:
    def __init__(self, output_dir):
        self.output_file = os.path.join(output_dir, 'image_urls.jsonl')
        self.lock = asyncio.Lock()

    async def save_image_urls(self, property_ref: str, image_urls: list):
        """Save image URLs to JSONL file with property reference."""
        if not image_urls:
            return

        data = {
            'systemReference': property_ref,
            'urls': image_urls,
            'timestamp': datetime.now(timezone.utc).isoformat()
        }

        async with self.lock:
            async with aiofiles.open(self.output_file, mode='a', encoding='utf-8') as f:
                await f.write(json.dumps(data, ensure_ascii=False) + '\n')
                await f.flush()

async def process_single_property(prop, agent_data, scrapfly_client: ScrapflyClient, progress: Progress, image_saver: ImageUrlSaver, session_name: str):
    """Process a single property."""
    client_key = scrapfly_client.key[-4:]
    property_url = prop['propertyUrl']
    
    # Skip if already processed
    if progress.was_processed(property_url):
        logger.debug(f"Skipping already processed URL: {property_url}")
        return

    # Check for duplicates before creating tasks
    property_id = re.search(r'/inmueble/(\d+)/', property_url)
    system_reference = f"P{property_id.group(1)}" if property_id else None
    if await duplicate_tracker.is_duplicate(system_reference):
        logger.info(f"Skipping duplicate property: {system_reference}")
        return

    try:
        # Create scrape config with session settings
        config = ScrapeConfig(
            url=property_url,
            **BASE_CONFIG,
            session=session_name,
            session_sticky_proxy=True
        )

        # Fetch property details
        result = await scrapfly_client.async_scrape(config)
        success = result.scrape_success

        if success:
            # Parse and process property
            property_details = parse_property_page(result.content)
            if property_details:
                prop.update(property_details)
                
                # Save image URLs if found
                if 'images' in prop and prop['images']:
                    await image_saver.save_image_urls(
                        system_reference,
                        prop['images']
                    )

                # Transform and save data
                transformed_data = transform_property_data(prop)
                if transformed_data:
                    await save_cleaned_data(transformed_data)
                    await save_raw_data(prop)
                    
        # Update progress regardless of success
        await progress.mark_url_processed(property_url, success, client_key)

    except Exception as e:
        logger.error(f"Error processing property {property_url}: {str(e)}")
        logger.debug("Exception details:", exc_info=True)
        await progress.mark_url_processed(property_url, False, client_key)

class ScrapflyManager:
    """Manages multiple Scrapfly clients and their usage."""
    def __init__(self):
        self.clients = []
        self.usage_counts = {}
        
        # Get all Scrapfly API keys from environment variables
        api_keys = []
        for i in range(1, 16):  # 1 to 15
            key_name = f"SCRAPFLY_KEY_{i}"
            key = os.getenv(key_name)  # Use os.getenv instead of os.environ
            if key:
                logger.debug(f"Found Scrapfly key {i}: {key[-4:]}")
                api_keys.append(key)
        
        if not api_keys:
            raise ValueError("No Scrapfly API keys found in environment variables")
            
        # Create clients for each API key
        for key in api_keys:
            client = ScrapflyClient(
                key=key,
                max_concurrent=50,
                **BASE_CONFIG  # Use BASE_CONFIG for all clients
            )
            self.clients.append(client)
            self.usage_counts[client] = 0
            
        logger.info(f"Initialized ScrapflyManager with {len(self.clients)} clients")

    def get_next_client(self) -> ScrapflyClient:
        """Get the next available client using least-used strategy."""
        if not self.clients:
            raise RuntimeError("No Scrapfly clients available")
            
        # Find client with lowest usage count
        client = min(self.usage_counts.items(), key=lambda x: x[1])[0]
        self.usage_counts[client] += 1
        return client

    def reset_usage_counts(self):
        """Reset usage counts for all clients."""
        for client in self.clients:
            self.usage_counts[client] = 0

    async def close_all(self):
        """Close all Scrapfly clients."""
        for client in self.clients:
            await client.close()

async def process_agent_batch(agent_batch, scrapfly_manager: ScrapflyManager, progress: Progress, image_saver: ImageUrlSaver):
    tasks = []
    for agent_data in agent_batch:
        client = scrapfly_manager.get_next_client()
        tasks.append(process_single_agent(agent_data, client, progress, image_saver))
    return await asyncio.gather(*tasks)

async def process_single_agent(agent_data, scrapfly_client, progress: Progress, image_saver: ImageUrlSaver):
    """Process a single agent's properties concurrently."""
    agent_url = agent_data['url']
    
    try:
        # Fetch all properties for this agent
        properties = await fetch_agent_properties(agent_url, scrapfly_client)
        
        if not properties:
            logger.warning(f"No properties found for agent: {agent_url}")
            return
        
        # Reuse session settings
        session_name = f"idealista_session_{uuid.uuid4()}_{scrapfly_client.key[-4:]}"
        
        # Filter out properties that have already been processed or are duplicates
        filtered_properties = []
        for prop in properties:
            property_url = prop['propertyUrl']
            property_id = re.search(r'/inmueble/(\d+)/', property_url)
            system_reference = f"P{property_id.group(1)}" if property_id else None

            if progress.was_processed(property_url):
                logger.debug(f"Skipping already processed URL: {property_url}")
                continue
            if await duplicate_tracker.is_duplicate(system_reference):
                logger.info(f"Skipping duplicate property: {system_reference}")
                continue

            filtered_properties.append(prop)

        if not filtered_properties:
            logger.info(f"No new properties to process for agent: {agent_url}")
            return

        # Process properties concurrently
        tasks = [
            process_single_property(prop, agent_data, scrapfly_client, progress, image_saver, session_name)
            for prop in filtered_properties
        ]

        # Run tasks concurrently
        await asyncio.gather(*tasks)
            
        logger.info(f"Completed processing agent: {agent_url}")
        
    except Exception as e:
        logger.error(f"Error processing agent {agent_url}: {str(e)}")
        logger.debug("Exception details:", exc_info=True)

async def fetch_agent_properties(agent_url: str, scrapfly_client: ScrapflyClient):
    """Fetch all properties from an agent's listings across all pages."""
    logger.info(f"Fetching properties for agent: {agent_url}")
    
    # First page to get total pages
    base_url = agent_url
    content = await fetch_page_content(
        base_url,
        agent_url,  # Use as referer
        scrapfly_client  # Pass the scrapfly client
    )
    
    if not content:
        logger.error(f"Failed to fetch first page for agent: {agent_url}")
        return []
        
    total_pages = await get_total_pages(content)
    logger.info(f"Found {total_pages} pages for agent: {agent_url}")
    
    # Generate URLs for all pages
    page_urls = [base_url]  # First page
    if total_pages > 1:
        page_urls.extend(f"{base_url}pagina-{i}.htm" for i in range(2, total_pages + 1))
    
    # Fetch all pages concurrently
    all_properties = []
    tasks = []
    
    for page_url in page_urls:
        tasks.append(fetch_page_content(
            page_url,
            agent_url,  # Use as referer
            scrapfly_client  # Pass the scrapfly client
        ))
    
    pages_content = await asyncio.gather(*tasks)
    
    # Parse properties from all pages
    for content in pages_content:
        if content:
            properties = await parse_listing_page(content)
            all_properties.extend(properties)
    
    logger.info(f"Found {len(all_properties)} properties for agent: {agent_url}")
    return all_properties

async def get_total_pages(html_content):
    """Extract total number of properties from title and calculate pages."""
    try:
        soup = BeautifulSoup(html_content, 'html.parser')
        total_elements = soup.find('span', class_='breadcrumb-info')
        if total_elements:
            total_text = total_elements.get_text(strip=True)
            match = re.search(r'of\s+(\d+)', total_text)
            if match:
                total_properties = int(match.group(1).replace('.', ''))
                # Calculate total pages (30 properties per page)
                return max(1, -(-total_properties // 30))  # Ceiling division
    except Exception as e:
        logger.error(f"Error calculating total pages: {str(e)}")
    return 1

# Configure encoding
ENCODING = 'utf-8'

async def load_agent_data():
    """Load agent data from property_agents.jsonl file."""
    agent_data_list = []
    try:
        async with aiofiles.open('property_agents.jsonl', 'r', encoding='utf-8') as agents_file:
            async for line in agents_file:
                line = line.strip()
                if line:  # Check if the line is not empty
                    try:
                        agent_data = json.loads(line)
                        agent_data_list.append(agent_data)
                    except json.JSONDecodeError as e:
                        logger.error(f"Error parsing JSON from line: {line}. Error: {str(e)}")
    except FileNotFoundError:
        logger.error("property_agents.jsonl file not found. Please ensure the file exists.")
        return []
    except Exception as e:
        logger.error(f"An error occurred while reading property_agents.jsonl: {str(e)}")
        return []

    if not agent_data_list:
        logger.error("No valid agent data found in property_agents.jsonl.")
        return []

    logger.info(f"Loaded {len(agent_data_list)} agents from property_agents.jsonl")
    return agent_data_list

class AgentData:
    """Manages agent data from property_agents.jsonl."""
    
    def __init__(self):
        self.agent_data: Dict[str, Dict] = {}
        self._load_data()

    def _load_data(self):
        """Load agent data into memory."""
        try:
            # Load property_agents.jsonl
            with open('property_agents.jsonl', 'r', encoding='utf-8') as f:
                for line in f:
                    agent = json.loads(line)
                    if 'url' in agent:
                        # Store by URL path to make lookup easier
                        url_path = urlparse(agent['url']).path
                        self.agent_data[url_path] = {
                            'owner_oid': agent['owner']['$oid'],
                            'super_agent_oid': agent['superAgent']['$oid'],
                            'firstName': agent['firstName'],
                            'email': agent['email'],
                            'phone': agent['phone']
                        }

            logger.info(f"Loaded {len(self.agent_data)} agents")
        except Exception as e:
            logger.error(f"Error loading agent data: {str(e)}")
            raise

    def get_agent_details(self, property_url: str) -> Optional[Dict]:
        """Get agent details from property URL."""
        try:
            # Extract agent path from property URL
            # e.g. from https://www.idealista.com/en/pro/quorum/inmueble/106088673/
            # get /en/pro/quorum
            url_parts = urlparse(property_url).path.split('/inmueble/')
            if len(url_parts) > 1:
                agent_path = url_parts[0]
                return self.agent_data.get(agent_path)
        except Exception as e:
            logger.error(f"Error getting agent details from URL {property_url}: {str(e)}")
        return None

# Initialize agent data globally
agent_data_manager = AgentData()

def update_property_data(property_data: Dict) -> Dict:
    """Update property data with agent details."""
    try:
        # Extract agent URL from property URL
        if 'propertyUrl' in property_data:
            url_parts = property_data['propertyUrl'].split('/inmueble/')
            if len(url_parts) > 1:
                agent_url = url_parts[0]
                
                # Get agent details
                agent_details = agent_data_manager.get_agent_details(agent_url)
                if agent_details:
                    # Update ownerDetails
                    if 'ownerDetails' in property_data:
                        property_data['ownerDetails']['email'] = agent_details.get('email')
                        property_data['ownerDetails']['phone'] = agent_details.get('phone')
                        property_data['ownerDetails']['name'] = agent_details.get('firstName')

                    # Update owner and superAgent
                    property_data['owner'] = agent_details['owner_oid']
                    property_data['superAgent'] = agent_details['super_agent_oid']

    except Exception as e:
        logger.error(f"Error updating property data with agent details: {str(e)}")
        
    return property_data

async def report_progress(progress: Progress):
    """Report current progress statistics."""
    stats = progress.get_total_progress()
    logger.info(f"Progress Report:")
    logger.info(f"Total Processed: {stats['total_processed']}")
    logger.info(f"Total Failed: {stats['total_failed']}")
    logger.info("Client Statistics:")
    for client_key, client_stats in stats['clients'].items():
        logger.info(f"Client {client_key}:")
        logger.info(f"  Processed: {client_stats['processed_count']}")
        logger.info(f"  Failed: {client_stats['failed_count']}")
        logger.info(f"  Last URL: {client_stats['last_processed_url']}")

async def main():
    """Main entry point with improved concurrency within agents."""
    try:
        # Initialize managers
        scrapfly_manager = ScrapflyManager()
        progress = Progress(OUTPUT_DIR)
        image_saver = ImageUrlSaver(OUTPUT_DIR)
        
        # Load existing references
        await duplicate_tracker.load_existing_refs()
        
        # Load agent data
        agent_data_list = await load_agent_data()
        
        # Process agents using a queue
        agent_queue = asyncio.Queue()
        for agent_data in agent_data_list:
            await agent_queue.put(agent_data)

        # Define worker tasks
        async def worker():
            while not agent_queue.empty():
                agent_data = await agent_queue.get()
                client = scrapfly_manager.get_next_client()
                await process_single_agent(agent_data, client, progress, image_saver)
                agent_queue.task_done()
                await progress.save()

        # Start workers
        num_workers = len(scrapfly_manager.clients)
        tasks = [asyncio.create_task(worker()) for _ in range(num_workers)]

        # Wait for all tasks to complete
        await agent_queue.join()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        
        # Final progress report
        await report_progress(progress)
        await scrapfly_manager.close_all()

    except Exception as e:
        logger.error(f"Error in main: {str(e)}")
        logger.debug("Exception details:", exc_info=True)
        raise

if __name__ == "__main__":
    logger.info("Script started")
    asyncio.run(main())
    logger.info("Script finished")
