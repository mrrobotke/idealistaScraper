import os
import json
import logging
from html_parser import clean_html_content
from transform_properties import transform_to_mongodb_format, load_agent_info

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def save_image_urls(image_urls_entry, output_file):
    """Save image URLs to a JSONL file."""
    try:
        with open(output_file, 'a', encoding='utf-8') as f:
            json.dump(image_urls_entry, f, ensure_ascii=False)
            f.write('\n')
    except Exception as e:
        logger.error(f"Error saving to image_urls.jsonl: {str(e)}")

def main():
    # Define input/output files relative to script location
    script_dir = os.path.dirname(os.path.abspath(__file__))
    html_file = os.path.join(script_dir, "output.html")
    agents_file = os.path.join(script_dir, "property_agents.jsonl")
    output_file = os.path.join(script_dir, "output.jsonl")
    image_urls_file = os.path.join(script_dir, "image_urls.jsonl")

    try:
        # Clean HTML and extract content
        content = clean_html_content(html_file)
        if not content:
            print("Failed to process HTML")
            exit(1)

        # Load agent information
        agency_ref = content.get('agencyReference') or content.get('advertiser_name') or 'Unknown'
        agent_info = load_agent_info(agents_file, agency_ref)

        advertiser_name = content.get('advertiser_name', 'Unknown Advertiser')
        development_name = content.get('development_name', 'Unknown Development')

        # Transform to MongoDB format
        transformed_data = transform_to_mongodb_format(content, agent_info, advertiser_name, development_name)
        if not transformed_data:
            print("Failed to transform data")
            exit(1)

        # Save image URLs if they exist
        if content.get('image_urls'):
            image_urls_entry = {
                "systemReference": transformed_data.get('systemReference'),
                "urls": content.get('image_urls', [])
            }
            save_image_urls(image_urls_entry, image_urls_file)

        # Save to JSONL file
        with open(output_file, 'a', encoding='utf-8') as f:
            json.dump(transformed_data, f, ensure_ascii=False)
            f.write('\n')

        print("Successfully processed HTML and saved to JSONL")

    except Exception as e:
        logger.error(f"Error processing HTML to JSONL: {str(e)}")
        print("Failed to process HTML")
        exit(1)

if __name__ == "__main__":
    main() 