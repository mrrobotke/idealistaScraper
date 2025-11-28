import json
import re
from loguru import logger
from bs4 import BeautifulSoup
import os
import aiofiles

class PropertyDataExtractor:
    def __init__(self):
        # Create logs directory
        logs_dir = os.path.join(os.path.dirname(__file__), 'logs')
        os.makedirs(logs_dir, exist_ok=True)
        
        # Configure logging
        logger.add(
            os.path.join(logs_dir, "property_extractor.log"),
            rotation="500 MB",
            level="INFO",
            format="{time:YYYY-MM-DD HH:mm:ss} | {level} | {module}:{function}:{line} | {message}"
        )

    def extract_description(self, content):
        """Extract property description from HTML content."""
        try:
            soup = BeautifulSoup(content, 'html.parser')
            description_div = soup.find('div', {'data-section-id': 'DESCRIPTION_DEFAULT'})
            if description_div:
                return description_div.get_text(strip=True)
            return None
        except Exception as e:
            logger.error(f"Error extracting description: {str(e)}")
            return None

    def extract_amenities(self, content):
        """Extract available amenities from JSON content."""
        try:
            # Find amenities section in content
            amenities_match = re.search(r'"__typename":"AmenitiesSection".*?"amenities":\[(.*?)\]', content)
            if not amenities_match:
                return []

            amenities_data = amenities_match.group(1)
            # Find all amenities with "available":true
            available_amenities = []
            for match in re.finditer(r'"available":true,"title":"([^"]+)"', amenities_data):
                available_amenities.append(match.group(1))

            return available_amenities
        except Exception as e:
            logger.error(f"Error extracting amenities: {str(e)}")
            return []

    def extract_house_rules(self, content):
        """Extract house rules from JSON content."""
        try:
            # Find policies section with house rules
            rules_match = re.search(r'"__typename":"PoliciesSection".*?"houseRules":\[(.*?)\]', content)
            if not rules_match:
                return []

            rules_data = rules_match.group(1)
            # Extract all rule titles
            rules = []
            for match in re.finditer(r'"title":"([^"]+)"', rules_data):
                rules.append(match.group(1))

            return rules
        except Exception as e:
            logger.error(f"Error extracting house rules: {str(e)}")
            return []

    def extract_property_name(self, content):
        """Extract property name from JSON content."""
        try:
            name_match = re.search(r'"__typename":"PdpTitleSection","title":"([^"]+)"', content)
            if name_match:
                return name_match.group(1)
            return None
        except Exception as e:
            logger.error(f"Error extracting property name: {str(e)}")
            return None

    async def process_property_data(self, property_id, content):
        """Process property data and return structured information."""
        try:
            property_data = {
                "propertyId": property_id,
                "name": self.extract_property_name(content),
                "description": self.extract_description(content),
                "amenities": self.extract_amenities(content),
                "houseRules": self.extract_house_rules(content)
            }
            
            logger.info(f"Successfully extracted data for property {property_id}")
            return property_data
            
        except Exception as e:
            logger.error(f"Error processing property {property_id}: {str(e)}")
            return None

    async def save_property_data(self, property_data, output_file="property_data.jsonl"):
        """Save property data to JSONL file."""
        try:
            if property_data:
                async with aiofiles.open(output_file, 'a') as f:
                    await f.write(json.dumps(property_data) + '\n')
                logger.info(f"Saved data for property {property_data['propertyId']}")
        except Exception as e:
            logger.error(f"Error saving property data: {str(e)}") 