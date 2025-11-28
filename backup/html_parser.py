import re
import json
import json5
from bs4 import BeautifulSoup
import logging
import os

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Constants for config files
CONFIG_DIR = os.path.join(os.path.dirname(__file__), 'configs')

def load_config(filename):
    """Load configuration from JSON file."""
    try:
        with open(os.path.join(CONFIG_DIR, filename), 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception as e:
        logger.error(f"Error loading config {filename}: {str(e)}")
        return {}

def clean_html_content(html_content):
    """Clean and extract relevant content from HTML."""
    try:
        # Load regex patterns
        patterns = load_config('regex_patterns.json')
        
        with open(html_content, 'r', encoding='utf-8') as f:
            html_str = f.read()
            
        soup = BeautifulSoup(html_str, 'html.parser')
        logger.info("Successfully loaded and parsed HTML content")
        
        content = {
            'titles': [],
            'paragraphs': [],
            'list_items': [],
            'images': [],
            'image_tags': [],
            'basic_features': [],
            'description': '',
            'propertyUrl': '',
            'propertyId': None,
            'location': '',
            'advertiser_name': None,
            'agency_ref': None,
            'development_name': None,
            'html_content': html_str,
            'agencyReference': None,
            'utag_data': None,
            'development_website': None
        }

        # Extract development name from the <title> tag
        title_tag = soup.find('title')
        if title_tag:
            content['development_name'] = title_tag.text.strip()
        else:
            content['development_name'] = 'Unknown Development'

        # Extract advertiser name from <div class="advertiser-info">
        advertiser_elem = soup.find('div', class_='advertiser-info')
        if advertiser_elem:
            name_elem = advertiser_elem.find('p', class_='advertiser-name')
            if name_elem:
                content['advertiser_name'] = name_elem.text.strip()
            else:
                content['advertiser_name'] = 'Unknown Advertiser'
        else:
            content['advertiser_name'] = 'Unknown Advertiser'

        # Extract description from <div class="comment">
        description_div = soup.find('div', class_='comment')
        if description_div:
            p_tag = description_div.find('p')
            if p_tag:
                content['description'] = p_tag.get_text(separator=' ', strip=True)
            else:
                content['description'] = ''
        else:
            content['description'] = ''

        # Extract basic features and amenities from <div class="details-property">
        details_property = soup.select_one('div[class="details-property"]')
        if details_property:
            logger.info("=" * 80)
            logger.info("FOUND DETAILS-PROPERTY SECTION")
            logger.info("=" * 80)
            logger.info(f"Raw HTML content of details-property:\n{details_property.prettify()}")
            logger.info("-" * 80)
            
            # Initialize new fields
            content['utilArea'] = 0
            content['floor'] = None
            content['orientation'] = []
            content['completedYear'] = None
            content['climateControl'] = []
            content['basic_features'] = []

            # Process all sections within details-property
            for section in details_property.find_all('div', class_='details-property_features'):
                # Get the section heading
                section_heading = section.find_previous('h2', class_='details-property-h2')
                section_name = section_heading.text.strip() if section_heading else ""
                logger.info("\nPROCESSING SECTION: " + "=" * 20)
                logger.info(f"Section Name: {section_name}")
                logger.info(f"Section HTML:\n{section.prettify()}")
                
                # Process list items in this section
                for li in section.find_all('li'):
                    feature_text = li.text.strip()
                    logger.info("\nProcessing Feature: " + "-" * 20)
                    logger.info(f"Feature Text: {feature_text}")
                    content['basic_features'].append(feature_text)

                    # Extract specific information based on section
                    if section_name == "Basic features":
                        # Extract built and floor area
                        area_match = re.search(patterns['area_pattern'], feature_text)
                        if area_match:
                            content['utilArea'] = float(area_match.group(2))
                            logger.info(f"Found utilArea: {content['utilArea']} (matched from: {feature_text})")

                        # Extract orientation
                        orientation_match = re.search(patterns['orientation_pattern'], feature_text)
                        if orientation_match:
                            content['orientation'] = [
                                direction.strip() 
                                for direction in orientation_match.group(1).split(',')
                            ]
                            logger.info(f"Found orientation: {content['orientation']} (matched from: {feature_text})")

                        # Extract completed year
                        year_match = re.search(patterns['year_pattern'], feature_text)
                        if year_match:
                            content['completedYear'] = int(year_match.group(1))
                            logger.info(f"Found completedYear: {content['completedYear']} (matched from: {feature_text})")

                    elif section_name == "Building":
                        # Extract floor information
                        floor_match = re.search(patterns['floor_pattern'], feature_text)
                        if floor_match:
                            content['floor'] = floor_match.group(1)
                            logger.info(f"Found floor: {content['floor']} (matched from: {feature_text})")
                        elif 'Ground floor' in feature_text:
                            content['floor'] = "Ground"
                            logger.info(f"Found floor: Ground (matched from: {feature_text})")

                    elif section_name == "Amenities":
                        # Extract climate control features
                        if 'Air conditioning' in feature_text:
                            content['climateControl'].append('Air Conditioning')
                            logger.info("Added Air Conditioning to climateControl")
                        elif 'Heat' in feature_text:
                            content['climateControl'].append('Heat')
                            logger.info("Added Heat to climateControl")

            logger.info("\n" + "=" * 80)
            logger.info("FINAL EXTRACTED CONTENT FROM DETAILS SECTION:")
            logger.info("=" * 80)
            logger.info(f"utilArea: {content['utilArea']}")
            logger.info(f"floor: {content['floor']}")
            logger.info(f"orientation: {content['orientation']}")
            logger.info(f"completedYear: {content['completedYear']}")
            logger.info(f"climateControl: {content['climateControl']}")
            logger.info("All basic features collected:")
            for idx, feature in enumerate(content['basic_features'], 1):
                logger.info(f"{idx}. {feature}")
            logger.info("=" * 80)
        else:
            logger.warning("COULD NOT FIND DETAILS-PROPERTY SECTION IN HTML")

        # Extract property ID and URL from the canonical link
        canonical_link = soup.find('link', {'rel': 'canonical'})
        if canonical_link:
            property_id_match = re.search(patterns['property_id_pattern'], canonical_link.get('href', ''))
            if property_id_match:
                content['propertyId'] = property_id_match.group(1)
                content['propertyUrl'] = f"/inmueble/{content['propertyId']}/"

        # Extract images and image tags from adMultimediasInfo JavaScript variable
        scripts = soup.find_all('script')
        content['image_urls'] = []  # New field to store full URLs
        for script in scripts:
            if not script.string:
                continue

            if 'var adMultimediasInfo =' in script.string:
                try:
                    script_content = script.string
                    match = re.search(patterns['multimedia_pattern'], script_content, re.DOTALL)
                    if match:
                        js_object_str = match.group(1)
                        image_info = json5.loads(js_object_str)
                        
                        if 'fullScreenGalleryPics' in image_info:
                            for img in image_info['fullScreenGalleryPics']:
                                if 'imageDataService' in img:
                                    url = img['imageDataService']
                                    # Modify image URL for higher quality
                                    modified_url = re.sub(r'/WEB_DETAIL.*?/0/', '/WEB_DETAIL_TOP-XL-L/0/', url)
                                    # Extract image filename from URL
                                    image_filename = modified_url.split('/')[-1]
                                    content['images'].append(image_filename)  # Store only filename
                                    content['image_urls'].append(modified_url)  # Store full URL
                                if 'tag' in img:
                                    content['image_tags'].append(img['tag'])
                        else:
                            logger.error("fullScreenGalleryPics not found in adMultimediasInfo.")
                    else:
                        logger.error("adMultimediasInfo not found in script content.")
                        continue
                except json5.JSONDecodeError as e:
                    logger.error(f"Error parsing image JSON: {str(e)}")
                    continue
                except Exception as e:
                    logger.error(f"Error processing images: {str(e)}")
                    continue

        # Extract agency reference and property URL from about-advertiser-name link
        agency_link = soup.select_one('a.about-advertiser-name')
        if agency_link:
            href = agency_link.get('href', '')
            # Extract agency reference (last part of href)
            content['agencyReference'] = href.rstrip('/').split('/')[-1]
            # Construct full property URL
            content['propertyUrl'] = f"https://www.idealista.com{href}"

        # Extract utag_data from script
        for script in scripts:
            if script.string and 'var utag_data =' in script.string:
                try:
                    # Extract utag_data JSON
                    match = re.search(patterns['utag_data_pattern'], script.string, re.DOTALL)
                    if match:
                        content['utag_data'] = json5.loads(match.group(1))
                        break  # Exit loop once found
                except Exception as e:
                    logger.error(f"Error parsing utag_data: {str(e)}")
                    content['utag_data'] = {}

        # Extract development website
        website_link = soup.find('a', class_='link-withered icon-new-tab')
        if website_link:
            content['development_website'] = website_link.get('href')

        logger.info("Final content being returned:")
        logger.info("Extracted fields:")
        logger.info(f"utilArea: {content.get('utilArea')}")
        logger.info(f"floor: {content.get('floor')}")
        logger.info(f"orientation: {content.get('orientation')}")
        logger.info(f"completedYear: {content.get('completedYear')}")
        logger.info(f"climateControl: {content.get('climateControl')}")
        logger.info(f"basic_features: {content.get('basic_features')}")
        
        return content

    except Exception as e:
        logger.error(f"Error cleaning HTML content: {str(e)}")
        logger.exception("Full traceback:")
        return None