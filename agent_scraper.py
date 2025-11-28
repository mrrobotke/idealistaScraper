from scrapfly import ScrapflyClient, ScrapeConfig, ScrapeApiResponse
import json
from bson import ObjectId
import os
import asyncio
from typing import List
import codecs
from agent_details_scraper import AgentDetailsScraper

# Initialize client with error handling
scrapfly = ScrapflyClient(key="scp-live-12be8337fd7b43088340c73ceb1838a1")
agent_details_scraper = AgentDetailsScraper(scrapfly)

# Clean up and organize the headers
headers = {
    "accept": "*/*",
    "content-type": "application/json",
    "origin": "https://www.idealista.com",
    "referer": "https://www.idealista.com/en/agencias-inmobiliarias/alicante/inmobiliarias",
    "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
}

def generate_mongodb_id():
    return ObjectId()

async def process_agency_data(agency):
    commercial_data = agency.get('commercialData', {})
    microsite = commercial_data.get('microsite', {})
    
    # Generate MongoDB compatible ObjectIDs
    shared_id = generate_mongodb_id()
    
    # Get base data
    base_data = {
        "firstname": commercial_data.get('name', ''),
        "url": microsite.get('urlWithParams', ''),
        "agencyReference": microsite.get('shortName', ''),
        "logo": commercial_data.get('logo', ''),
        "agentID": commercial_data.get('id', ''),
        "owner": {"$oid": str(shared_id)},
        "superAgent": {"$oid": str(shared_id)}
    }
    
    # Get additional details
    if base_data['agentID'] and base_data['url']:
        additional_details = await agent_details_scraper.get_agent_details(
            base_data['agentID'],
            base_data['url']
        )
        base_data.update(additional_details)
    
    return base_data

def get_scrape_config(page_number: int) -> ScrapeConfig:
    return ScrapeConfig(
        url="https://www.idealista.com/en/zoneexperts",
        proxy_pool="public_residential_pool",
        asp=True,
        headers=headers,
        method="POST",
        body=json.dumps({
            "location": "0-EU-ES-03",
            "operation": "SALE",
            "typology": "HOUSING",
            "minPrice": 0,
            "maxPrice": None,
            "languages": [],
            "pageNumber": page_number
        }, ensure_ascii=False)
    )

async def scrape_page(page_number: int) -> List[dict]:
    try:
        result = await scrapfly.async_scrape(get_scrape_config(page_number))
        response_data = json.loads(result.content)
        agencies = response_data.get('body', {}).get('agenciesListing', {}).get('matchingAgencies', [])
        
        # Process each agency with additional details
        tasks = [process_agency_data(agency) for agency in agencies]
        return await asyncio.gather(*tasks)
    except Exception as e:
        print(f"Error scraping page {page_number}: {str(e)}")
        return []

async def main():
    # First, get the total number of pages
    first_page = await scrapfly.async_scrape(get_scrape_config(1))
    first_page_data = json.loads(first_page.content)
    pagination = first_page_data.get('body', {}).get('pagination', {})
    total_pages = pagination.get('pages', 0)
    
    print(f"Found {total_pages} pages to scrape")
    
    # Create scraping tasks for all pages
    tasks = []
    for page in range(1, total_pages + 1):
        tasks.append(scrape_page(page))
    
    # Execute tasks in batches of 50 (concurrency limit)
    output_file = 'agent_properties.jsonl'
    
    # Use Scrapfly's built-in concurrency control
    results = await asyncio.gather(*tasks)
    
    # Write results to file using UTF-8 encoding
    with codecs.open(output_file, 'w', encoding='utf-8') as f:
        for page_results in results:
            for agency_data in page_results:
                f.write(json.dumps(agency_data, ensure_ascii=False) + '\n')
    
    print(f"Completed scraping {total_pages} pages. Data saved to {output_file}")

if __name__ == "__main__":
    asyncio.run(main())