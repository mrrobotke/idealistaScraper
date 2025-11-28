import os
import json
import asyncio
import aiofiles
import aiohttp
from scrapfly import ScrapeConfig, ScrapflyClient
from loguru import logger
import re
from urllib.parse import urlparse, parse_qs, urlencode
import base64
from PIL import Image
import piexif
from datetime import datetime
import random
from pathlib import Path
import torch
import torch.nn.functional as F
from PIL import Image, ImageEnhance
import numpy as np
import cv2
from concurrent.futures import ThreadPoolExecutor
import multiprocessing
from functools import partial
import psutil

# Initialize Scrapfly client
SCRAPFLY = ScrapflyClient(
    key=os.environ["SCRAPFLY_KEY"],
    max_concurrent=10
)

# Create directories
BASE_DIR = os.path.dirname(__file__)
LOGS_DIR = os.path.join(BASE_DIR, 'logs')
OUTPUT_DIR = os.path.join(BASE_DIR, "airbnb_output")
IMAGES_DIR = os.path.join(OUTPUT_DIR, "images")
XHR_DIR = os.path.join(OUTPUT_DIR, "xhr_responses")

# Create all required directories
for directory in [LOGS_DIR, OUTPUT_DIR, IMAGES_DIR, XHR_DIR]:
    os.makedirs(directory, exist_ok=True)

# Configure logging
logger.add(
    os.path.join(LOGS_DIR, "airbnb_scraper.log"),
    rotation="500 MB",
    level="INFO",
    format="{time:YYYY-MM-DD HH:mm:ss} | {level} | {module}:{function}:{line} | {message}"
)

BASE_HEADERS = {
    'X-Airbnb-API-Key': 'd306zoyjsyarp7ifhu67rjxn52tv0t20',
    'X-Airbnb-GraphQL-Platform-Client': 'minimalist-niobe',
    'X-Airbnb-GraphQL-Platform': 'web',
    'Content-Type': 'application/json',
    'X-CSRF-Without-Token': '1',
    'X-Airbnb-Supports-Airlock-V2': 'true',
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36',
}

BASE_CONFIG = {
    "country": "US",
    "asp": True,
    "render_js": True,
    "proxy_pool": "public_datacenter_pool",
    "headers": BASE_HEADERS,
    "cache": False,
    "retry": True,
    "dns": True,
    "ssl": True,
    "auto_scroll": True,
    "rendering_wait": 5000,
    "debug": True  # Enable debug mode
}

# Add camera models for metadata
CAMERA_MODELS = [
    {
        'make': 'Canon',
        'model': 'EOS 5D Mark IV',
        'lens': 'EF 24-70mm f/2.8L II USM',
        'lens_make': 'Canon',
        'software': 'Adobe Photoshop CC 2024',
        'iso_range': (100, 3200),
        'focal_lengths': [24, 28, 35, 50, 70],
        'f_stops': [2.8, 3.2, 4.0, 5.6, 8.0, 11.0],
        'exposure_times': ['1/60', '1/125', '1/250', '1/500', '1/1000']
    },
    {
        'make': 'Nikon',
        'model': 'D850',
        'lens': 'NIKKOR 24-70mm f/2.8E ED VR',
        'lens_make': 'Nikon',
        'software': 'Adobe Lightroom Classic',
        'iso_range': (64, 1600),
        'focal_lengths': [24, 28, 35, 50, 70],
        'f_stops': [2.8, 3.2, 4.0, 5.6, 8.0, 11.0],
        'exposure_times': ['1/60', '1/125', '1/250', '1/500', '1/1000']
    },
    {
        'make': 'Sony',
        'model': 'A7R IV',
        'lens': 'FE 24-70mm F2.8 GM',
        'lens_make': 'Sony',
        'software': 'Capture One 24',
        'iso_range': (100, 2000),
        'focal_lengths': [24, 28, 35, 50, 70],
        'f_stops': [2.8, 3.2, 4.0, 5.6, 8.0, 11.0],
        'exposure_times': ['1/60', '1/125', '1/250', '1/500', '1/1000']
    }
]

# Configure number of workers based on CPU cores
NUM_CPU_CORES = multiprocessing.cpu_count()
# Use 75% of available cores for processing
MAX_WORKERS = max(int(NUM_CPU_CORES * 0.75), 1)
IMAGE_BATCH_SIZE = MAX_WORKERS * 2  # Process twice as many images as workers

logger.info(f"System has {NUM_CPU_CORES} CPU cores")
logger.info(f"Using {MAX_WORKERS} workers for concurrent image processing")

def log_cpu_usage():
    """Log current CPU usage."""
    cpu_percent = psutil.cpu_percent(interval=1, percpu=True)
    avg_usage = sum(cpu_percent) / len(cpu_percent)
    logger.info(f"CPU Usage per core: {cpu_percent}")
    logger.info(f"Average CPU Usage: {avg_usage:.1f}%")

def generate_exif_data(image_path, camera_info):
    """Generate professional EXIF data for an image."""
    # Create EXIF data structure
    exif_dict = {
        "0th": {},
        "Exif": {},
        "GPS": {},
        "1st": {},
        "thumbnail": None
    }
    
    # Get image dimensions
    with Image.open(image_path) as img:
        width, height = img.size
    
    # Basic EXIF information
    exif_dict["0th"].update({
        piexif.ImageIFD.Make: camera_info['make'].encode(),
        piexif.ImageIFD.Model: camera_info['model'].encode(),
        piexif.ImageIFD.Software: camera_info['software'].encode(),
        piexif.ImageIFD.ImageWidth: width,
        piexif.ImageIFD.ImageLength: height,
        piexif.ImageIFD.Copyright: f"© {datetime.now().year} Artspeak Photography".encode()
    })
    
    # Detailed EXIF information
    iso = random.randint(*camera_info['iso_range'])
    focal_length = random.choice(camera_info['focal_lengths'])
    f_stop = random.choice(camera_info['f_stops'])
    exposure_time = random.choice(camera_info['exposure_times'])
    
    # Convert exposure time fraction to rational
    num, denom = map(int, exposure_time.split('/'))
    exposure_rational = (num, denom)
    
    exif_dict["Exif"].update({
        piexif.ExifIFD.DateTimeOriginal: datetime.now().strftime("%Y:%m:%d %H:%M:%S").encode(),
        piexif.ExifIFD.LensMake: camera_info['lens_make'].encode(),
        piexif.ExifIFD.LensModel: camera_info['lens'].encode(),
        piexif.ExifIFD.ISOSpeedRatings: iso,
        piexif.ExifIFD.FocalLength: (int(focal_length * 10), 10),
        piexif.ExifIFD.FNumber: (int(f_stop * 10), 10),
        piexif.ExifIFD.ExposureTime: exposure_rational,
        piexif.ExifIFD.ColorSpace: 1,  # sRGB
        piexif.ExifIFD.ExifVersion: b'0231',
        piexif.ExifIFD.UserComment: b"Professional Real Estate Photography"
    })
    
    return piexif.dump(exif_dict)

async def save_xhr_response(property_id, response_data, index):
    """Save XHR response to file for debugging."""
    filename = f"{property_id}_xhr_{index}.json"
    filepath = os.path.join(XHR_DIR, filename)
    async with aiofiles.open(filepath, 'w', encoding='utf-8') as f:
        await f.write(json.dumps(response_data, indent=2))
    logger.info(f"Saved XHR response to {filepath}")

async def download_image(session, url, folder_path):
    """Download an image and save it to the specified folder using original filename."""
    try:
        # Extract original filename from URL (before any query parameters)
        base_url = url.split('?')[0]
        filename = base_url.split('/')[-1]
        filepath = os.path.join(folder_path, filename)
        
        # Skip if file already exists
        if os.path.exists(filepath):
            logger.info(f"Skipping existing file: {filename}")
            return True
        
        async with session.get(url) as response:
            if response.status == 200:
                async with aiofiles.open(filepath, mode='wb') as f:
                    await f.write(await response.read())
                logger.info(f"Downloaded {filename}")
                return True
            else:
                logger.error(f"Failed to download image {url}: Status {response.status}")
                return False
    except Exception as e:
        logger.error(f"Error downloading image {url}: {str(e)}")
        return False

def extract_property_id(url):
    """Extract property ID from Airbnb URL."""
    match = re.search(r'/rooms/(\d+)', url)
    if match:
        return match.group(1)
    return None

def extract_image_urls(content):
    """Extract image URLs from content using regex and filter appropriately."""
    # First, find all potential image URLs
    pattern = r'https://a0\.muscache\.com/im/pictures/hosting/Hosting-[^"\s]+?\.(?:jpeg|jpg|png)'
    urls = re.findall(pattern, content)
    
    # Process and filter URLs
    clean_urls = set()
    for url in urls:
        # Split URL at '?' and take only the base URL
        base_url = url.split('?')[0]
        # Split at spaces or commas (in case URLs are concatenated)
        base_url = base_url.split()[0].split(',')[0]
        # Only include URLs that end with image extensions
        if base_url.endswith(('.jpeg', '.jpg', '.png')):
            clean_urls.add(base_url)
    
    logger.info(f"Found {len(clean_urls)} unique image URLs after cleaning")
    return list(clean_urls)

# Function to enhance image quality
def enhance_image_quality(img_path, output_path, camera_info):
    """Enhanced version with better error handling and progress tracking."""
    try:
        with Image.open(img_path) as img:
            if img.mode in ('RGBA', 'P'):
                img = img.convert('RGB')
            
            # Process image enhancement in memory
            img_array = np.array(img)
            
            # Upscale using numpy operations (faster than PIL)
            scale_factor = 4
            h, w = img_array.shape[:2]
            img_array = cv2.resize(
                img_array, 
                (w * scale_factor, h * scale_factor), 
                interpolation=cv2.INTER_LANCZOS4
            )
            
            # Apply enhancements using optimized numpy operations
            img_array = cv2.detailEnhance(img_array, sigma_s=10, sigma_r=0.15)
            img_array = cv2.convertScaleAbs(img_array, alpha=1.1, beta=5)
            
            # Sharpen using unsharp mask
            gaussian = cv2.GaussianBlur(img_array, (0, 0), 3)
            img_array = cv2.addWeighted(img_array, 1.5, gaussian, -0.5, 0)
            
            # Convert back to PIL for saving
            enhanced_img = Image.fromarray(img_array)
            
            # Save with maximum quality
            enhanced_img.save(
                output_path,
                'PNG',
                optimize=False,
                quality=100,
                icc_profile=img.info.get('icc_profile'),
                dpi=(300, 300)
            )
            
            # Add EXIF data
            exif_data = generate_exif_data(output_path, camera_info)
            enhanced_img.save(
                output_path,
                'PNG',
                exif=exif_data,
                quality=100,
                optimize=False,
                icc_profile=img.info.get('icc_profile'),
                dpi=(300, 300)
            )
            
            return True
            
    except Exception as e:
        logger.error(f"Error enhancing image {img_path}: {str(e)}")
        return False

async def process_images(property_id):
    """Process all images concurrently using ThreadPoolExecutor."""
    source_dir = os.path.join(IMAGES_DIR, property_id)
    png_dir = os.path.join(source_dir, 'pngimages')
    os.makedirs(png_dir, exist_ok=True)
    
    # Select random camera model for this property
    camera_info = random.choice(CAMERA_MODELS)
    logger.info(f"Using camera model: {camera_info['make']} {camera_info['model']}")
    
    # Get list of all images to process
    image_files = [
        f for f in os.listdir(source_dir)
        if f.lower().endswith(('.jpg', '.jpeg', '.png'))
        and not os.path.isdir(os.path.join(source_dir, f))
    ]
    
    if not image_files:
        logger.warning(f"No images found in {source_dir}")
        return
    
    total_images = len(image_files)
    logger.info(f"Found {total_images} images to process")
    log_cpu_usage()
    
    # Process images in parallel batches
    completed = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        # Process images in batches
        for i in range(0, total_images, IMAGE_BATCH_SIZE):
            batch = image_files[i:min(i + IMAGE_BATCH_SIZE, total_images)]
            logger.info(f"Processing batch of {len(batch)} images (Total progress: {completed}/{total_images})")
            
            # Create futures for batch
            futures = []
            for img_file in batch:
                source_path = os.path.join(source_dir, img_file)
                
                # Generate camera-specific filename
                if camera_info['make'] == 'Canon':
                    filename = f"IMG_{random.randint(1000, 9999)}.PNG"
                elif camera_info['make'] == 'Sony':
                    filename = f"DSC{random.randint(10000, 99999)}.PNG"
                else:  # Nikon
                    filename = f"DSC_{random.randint(1000, 9999)}.PNG"
                
                output_path = os.path.join(png_dir, filename)
                
                # Add task to futures
                futures.append(
                    executor.submit(
                        enhance_image_quality,
                        source_path,
                        output_path,
                        camera_info
                    )
                )
            
            # Process batch futures
            for future in futures:
                try:
                    success = await asyncio.wrap_future(future)
                    if success:
                        completed += 1
                        if completed % MAX_WORKERS == 0:  # Log CPU usage periodically
                            log_cpu_usage()
                except Exception as e:
                    logger.error(f"Error processing image: {str(e)}")
            
            logger.info(f"Completed batch. Progress: {completed}/{total_images}")
    
    logger.info(f"Completed processing all {completed} images for property {property_id}")
    log_cpu_usage()

async def process_property(url):
    """Process a single property URL and return XHR file path."""
    try:
        property_id = extract_property_id(url)
        if not property_id:
            logger.error(f"Could not extract property ID from URL: {url}")
            return None
            
        logger.info(f"Processing property ID: {property_id}")
        
        # Create folder for property images
        folder_path = os.path.join(IMAGES_DIR, property_id)
        os.makedirs(folder_path, exist_ok=True)
        
        # Update BASE_CONFIG headers with referer
        config_with_referer = BASE_CONFIG.copy()
        config_with_referer['headers'] = BASE_HEADERS.copy()
        config_with_referer['headers']['Referer'] = url
        
        # Configure Scrapfly request
        config = ScrapeConfig(
            url=url,
            method="GET",
            **config_with_referer
        )
        
        # Make the request
        logger.info(f"Making Scrapfly request for property {property_id}")
        result = await SCRAPFLY.async_scrape(config)
        
        if not result.scrape_success:
            logger.error(f"Failed to fetch data for property {property_id}")
            return None
            
        # Save raw response content and get the file path
        xhr_path = os.path.join(XHR_DIR, f"{property_id}_raw_response.html")
        async with aiofiles.open(xhr_path, 'w', encoding='utf-8') as f:
            await f.write(result.content)
        logger.info(f"Saved raw response to {xhr_path}")
        
        # Extract image URLs directly from content
        image_urls = extract_image_urls(result.content)
        
        if not image_urls:
            logger.warning(f"No images found for property {property_id}")
            return {
                'property_id': property_id,
                'success': False,
                'xhr_path': xhr_path
            }
        
        logger.info(f"Found {len(image_urls)} images for property {property_id}")
        
        # Add download task to global queue
        await image_queue.put({
            'property_id': property_id,
            'urls': image_urls,
            'folder_path': folder_path
        })
        
        # Return immediately after queueing images
        return {
            'property_id': property_id,
            'success': True,
            'xhr_path': xhr_path
        }
            
    except Exception as e:
        logger.error(f"Error processing URL {url}: {str(e)}")
        logger.exception("Full traceback:")
        return None

async def image_processor():
    """Background task to process images from queue."""
    while True:
        try:
            # Get batch of images to process
            batch = []
            try:
                # Get first item
                item = await image_queue.get()
                batch.append(item)
                
                # Try to get more items without waiting
                for _ in range(MAX_BATCH_SIZE - 1):
                    try:
                        item = image_queue.get_nowait()
                        batch.append(item)
                    except asyncio.QueueEmpty:
                        break
                        
            except asyncio.CancelledError:
                break
            
            # Process batch concurrently
            tasks = []
            for item in batch:
                # Download images
                async with aiohttp.ClientSession() as session:
                    download_tasks = [
                        download_image(session, url, item['folder_path'])
                        for url in item['urls']
                    ]
                    download_results = await asyncio.gather(*download_tasks)
                    
                    successful = sum(1 for r in download_results if r)
                    logger.info(f"Downloaded {successful} images for property {item['property_id']}")
                
                # Queue image processing
                tasks.append(process_images(item['property_id']))
            
            # Process all properties' images concurrently
            await asyncio.gather(*tasks)
            
            # Mark tasks as done
            for _ in batch:
                image_queue.task_done()
                
        except Exception as e:
            logger.error(f"Error in image processor: {str(e)}")
            await asyncio.sleep(1)

async def main():
    """Main function to process all URLs."""
    try:
        # Start image processor
        processor_task = asyncio.create_task(image_processor())
        
        # Read URLs from file
        with open('airbnb_urls.txt', 'r') as f:
            urls = [line.strip() for line in f if line.strip()]
        
        logger.info(f"Processing {len(urls)} URLs")
        
        # Process URLs concurrently but with controlled concurrency
        semaphore = asyncio.Semaphore(5)  # Limit concurrent processing
        
        async def process_with_semaphore(url):
            async with semaphore:
                return await process_property(url)
        
        tasks = [process_with_semaphore(url) for url in urls]
        results = await asyncio.gather(*tasks)
        
        # Wait for all image processing to complete
        await image_queue.join()
        
        # Cancel image processor
        processor_task.cancel()
        try:
            await processor_task
        except asyncio.CancelledError:
            pass
        
        successful = sum(1 for r in results if r and r.get('success'))
        logger.info(f"Successfully processed {successful} out of {len(urls)} properties")
        
    except Exception as e:
        logger.error(f"Error in main process: {str(e)}")
        logger.exception("Full traceback:")

# Add at the top of the file with other globals
image_queue = asyncio.Queue()
MAX_BATCH_SIZE = 10  # Maximum number of properties to process at once

if __name__ == "__main__":
    logger.info("Starting Airbnb image scraper")
    asyncio.run(main())
    logger.info("Scraping completed")