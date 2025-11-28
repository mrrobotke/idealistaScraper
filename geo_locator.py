from typing import Optional, Dict, Tuple
from geopy.geocoders import Nominatim
from geopy.location import Location
from bs4 import BeautifulSoup

def parse_location_html(html_content: str) -> Dict[str, str]:
    """
    Parse location information from HTML content.
    
    Args:
        html_content: HTML string containing location information
        
    Returns:
        Dictionary containing parsed location components
    """
    soup = BeautifulSoup(html_content, 'html.parser')
    location_items = soup.select('#headerMap .header-map-list')
    
    location_data = {}
    if location_items:
        # Parse from bottom up as the HTML structure is hierarchical
        items = [item.get_text(strip=True) for item in location_items]
        
        # Parse the region/province string
        if len(items) >= 1:
            region_parts = items[-1].split(',')
            if len(region_parts) == 2:
                location_data['province'] = region_parts[1].strip()
                location_data['region'] = region_parts[0].strip()
        
        # Municipality
        if len(items) >= 2:
            location_data['municipality'] = items[-2]
            
        # District
        if len(items) >= 3:
            location_data['district'] = items[-3].replace('District ', '')
            
        # Urbanisation/Subdistrict
        if len(items) >= 4:
            location_data['urbanisation'] = items[-4].replace('Subdistrict ', '')
            
        # Default country for this case
        location_data['country'] = 'Spain'
        
    return location_data

def get_location_details(location_data: Dict[str, str]) -> Tuple[Optional[str], Optional[str], Optional[str], Optional[str], Optional[str]]:
    """
    Process location data and return standardized components.
    
    Args:
        location_data: Dictionary containing parsed location components
        
    Returns:
        Tuple containing (country, province, municipality, urbanisation, address)
    """
    country = location_data.get('country')
    province = location_data.get('province')
    municipality = location_data.get('municipality')
    urbanisation = location_data.get('urbanisation')
    
    # Construct full address
    address_parts = []
    if urbanisation:
        address_parts.append(urbanisation)
    if location_data.get('district'):
        address_parts.append(location_data['district'])
    if municipality:
        address_parts.append(municipality)
    if province:
        address_parts.append(province)
    if country:
        address_parts.append(country)
    
    address = ', '.join(address_parts) if address_parts else None
    
    return country, province, municipality, urbanisation, address

def main():
    """Main function to demonstrate location parsing."""
    # Example HTML content
    html_content = """
    <div id="mapWrapper" class="ide-box-detail overlay-box">
        <div id="headerMap" class="clearfix">
            <h2 class="ide-box-detail-h2">Location</h2>
            <ul>
                <li class="header-map-list">Subdistrict Los Álamos</li>
                <li class="header-map-list">District Playamar</li>
                <li class="header-map-list">Torremolinos</li>
                <li class="header-map-list">Costa del Sol Occidental-Benalmádena region-Costa, Malaga</li>
            </ul>
        </div>
    </div>
    """
    
    location_data = parse_location_html(html_content)
    country, province, municipality, urbanisation, address = get_location_details(location_data)
    
    print("Country:", country)
    print("Province:", province)
    print("Municipality:", municipality)
    print("Urbanisation:", urbanisation)
    print("Address:", address)

if __name__ == "__main__":
    main()