from scrapfly import ScrapflyClient, ScrapeConfig
import json
import re
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse
import tldextract
import asyncio
from typing import Dict, Optional

class AgentDetailsScraper:
    def __init__(self, scrapfly_client: ScrapflyClient):
        self.scrapfly = scrapfly_client
        self.base_headers = {
            "accept": "application/json, text/javascript, */*; q=0.01",
            "accept-language": "en-US,en;q=0.9",
            "content-type": "application/json",
            "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            "x-requested-with": "XMLHttpRequest",
            "sec-ch-ua": '"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"',
            "sec-ch-ua-mobile": "?0",
            "sec-ch-ua-platform": "macOS",
            "sec-fetch-dest": "empty",
            "sec-fetch-mode": "cors",
            "sec-fetch-site": "same-origin",
            "priority": "u=1, i"
        }
        
        # Cookie string from the curl request
        self.cookies = {
            "datadome": "W3Q5D29aJHa1SVgJAHP8MBoK4wrE6~lKnl~2IUOoZMGBNV7ehReA3F7adQqbltgKGqDUpXsZEM0oxko0fnS4PUTygfeDcIq0Rxj6VpiKUM4zjX8vH7QUSwP46fz4qUmI",
            "_last_search": "agency",
            "SESSION": "f210a8a454e0afe2~5f3921da-9da0-4583-8fb0-385dd5bfc418"
        }

    async def get_phone_numbers(self, agent_id: str) -> list:
        """Fetch phone numbers for an agent."""
        try:
            # Create headers with referer for this specific request
            headers = self.base_headers.copy()
            headers["referer"] = f"https://www.idealista.com/en/pro/comaskey/"
            
            # Try both endpoint formats
            endpoints = [
                f"https://www.idealista.com/ajax/offices/{agent_id}/contact-phones",
                f"https://www.idealista.com/en/ajax/offices/{agent_id}/contact-phones",
                f"https://www.idealista.com/ajax/offices/{agent_id}/contact-phones/"
            ]
            
            for endpoint in endpoints:
                try:
                    result = await self.scrapfly.async_scrape(ScrapeConfig(
                        url=endpoint,
                        headers=headers,
                        cookies=self.cookies,
                        asp=True
                    ))
                    
                    if result.content:
                        try:
                            phone_data = json.loads(result.content)
                            phones = phone_data.get('phones', [])
                            if phones:
                                return phones
                        except json.JSONDecodeError:
                            continue
                except Exception:
                    continue
            
            return []
        except Exception as e:
            print(f"Error fetching phone numbers for agent {agent_id}: {str(e)}")
            return []

    async def get_address(self, agent_url: str) -> str:
        """Extract address from agent's page."""
        try:
            # Add referer for this specific request
            headers = self.base_headers.copy()
            headers["referer"] = agent_url
            
            result = await self.scrapfly.async_scrape(ScrapeConfig(
                url=agent_url,
                headers=headers,
                cookies=self.cookies,
                asp=True
            ))
            soup = BeautifulSoup(result.content, 'html.parser')
            
            # Try different selectors for address
            location_button = soup.find('button', {'class': ['location', 'showMap', 'icon-location']})
            if location_button:
                location_texts = location_button.find_all('span', {'class': 'location-text'})
                if location_texts:
                    return ' '.join(text.get_text(strip=True) for text in location_texts)
            
            # Fallback: try to find address in other common locations
            address_div = soup.find('div', {'class': 'office-address'}) or \
                         soup.find('div', {'class': 'address'})
            if address_div:
                return address_div.get_text(strip=True)
                
            return ""
        except Exception as e:
            print(f"Error fetching address from {agent_url}: {str(e)}")
            return ""

    async def get_website_and_email(self, agent_url: str) -> tuple[str, str]:
        """Extract website URL and email from agent's page."""
        try:
            # Add referer for this specific request
            headers = self.base_headers.copy()
            headers["referer"] = agent_url
            
            result = await self.scrapfly.async_scrape(ScrapeConfig(
                url=agent_url,
                headers=headers,
                cookies=self.cookies,
                asp=True
            ))
            soup = BeautifulSoup(result.content, 'html.parser')
            
            # Try multiple selectors for website link
            website_link = soup.find('a', {'class': 'icon-new-tab'}) or \
                          soup.find('a', {'rel': 'nofollow noopener'}) or \
                          soup.find('a', string=re.compile(r'Go to.*website', re.I))
            
            if not website_link:
                return "", ""
                
            website_url = website_link.get('href', '')
            if not website_url:
                return "", ""
            
            try:
                # Follow the website URL to get the final URL after redirects
                website_result = await self.scrapfly.async_scrape(ScrapeConfig(
                    url=website_url,
                    headers=self.base_headers,
                    cookies=self.cookies,
                    asp=True
                ))
                
                # Get final URL from response
                final_url = website_url
                if 'location' in website_result.headers:
                    final_url = website_result.headers['location']
                elif website_result.content:
                    # Try to find email in the content
                    domain_info = tldextract.extract(website_url)
                    domain = f"{domain_info.domain}.{domain_info.suffix}"
                    email_pattern = rf'\b[A-Za-z0-9._%+-]+@{re.escape(domain)}\b'
                    emails = re.findall(email_pattern, website_result.content)
                    if emails:
                        return website_url, emails[0]
                
                return final_url, ""
            except Exception as e:
                print(f"Error following website URL {website_url}: {str(e)}")
                return website_url, ""
            
        except Exception as e:
            print(f"Error fetching website and email from {agent_url}: {str(e)}")
            return "", ""

    async def get_agent_details(self, agent_id: str, agent_url: str) -> Dict[str, str]:
        """Get all details for an agent."""
        phones, address, (website, email) = await asyncio.gather(
            self.get_phone_numbers(agent_id),
            self.get_address(agent_url),
            self.get_website_and_email(agent_url)
        )
        
        return {
            "phone": phones[0] if phones else "",
            "address": address,
            "agentWebsite": website,
            "email": email
        }

async def test_scraper():
    """Test function for the scraper."""
    scrapfly = ScrapflyClient(key="scp-live-12be8337fd7b43088340c73ceb1838a1")
    scraper = AgentDetailsScraper(scrapfly)
    
    # Test data
    test_agent = {
        "firstname": "Comaskey Properties",
        "url": "https://www.idealista.com/en/pro/comaskey/venta-viviendas/alicante/",
        "agencyReference": "comaskey",
        "logo": "https://st3.idealista.com/9e/10/ea/comaskey.gif",
        "agentID": 260397604,
        "owner": {"$oid": "675d5b0c575cb92491fc5a07"},
        "superAgent": {"$oid": "675d5b0c575cb92491fc5a07"}
    }
    
    print("Testing agent details scraper with:")
    print(f"Agent Name: {test_agent['firstname']}")
    print(f"Agent ID: {test_agent['agentID']}")
    print(f"Agent URL: {test_agent['url']}")
    print("\nFetching details...")
    
    # Test phone numbers first
    print("\nTesting phone numbers:")
    phones = await scraper.get_phone_numbers(str(test_agent['agentID']))
    print(json.dumps(phones, indent=2))
    
    # Then test full details
    print("\nTesting full details:")
    details = await scraper.get_agent_details(
        str(test_agent['agentID']),
        test_agent['url']
    )
    
    print("\nFinal Results:")
    print(json.dumps(details, indent=2, ensure_ascii=False))

if __name__ == "__main__":
    asyncio.run(test_scraper()) 