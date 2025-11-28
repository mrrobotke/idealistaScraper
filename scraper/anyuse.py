import json
from typing import Dict, List, Set
from urllib.parse import urlparse
import re

def read_jsonl_file(file_path: str) -> List[Dict]:
    """
    Read a JSONL file and return its contents as a list of dictionaries.
    
    Args:
        file_path: Path to the JSONL file
        
    Returns:
        List of dictionaries containing the JSONL data
    """
    data = []
    with open(file_path, 'r', encoding='utf-8') as f:
        for line in f:
            if line.strip():  # Skip empty lines
                data.append(json.loads(line.strip()))
    return data

def read_json_file(file_path: str) -> List[Dict]:
    """
    Read a JSON file and return its contents.
    
    Args:
        file_path: Path to the JSON file
        
    Returns:
        Data from the JSON file
    """
    with open(file_path, 'r', encoding='utf-8') as f:
        return json.load(f)

def is_valid_url(url: str) -> bool:
    """
    Check if the URL is valid and doesn't contain spaces in the last part.
    
    Args:
        url: URL to validate
        
    Returns:
        bool: True if URL is valid, False otherwise
    """
    try:
        parsed = urlparse(url)
        path_parts = parsed.path.split('/')
        return all(not part.isspace() and ' ' not in part for part in path_parts if part)
    except:
        return False

def find_duplicates_and_invalid_urls(agents: List[Dict]) -> tuple[List[Dict], List[Dict]]:
    """
    Find duplicate agents and invalid URLs using URL as the key field.
    
    Args:
        agents: List of agent dictionaries
        
    Returns:
        Tuple of (valid_agents, duplicate_or_invalid_agents)
    """
    seen_urls = {}
    valid_agents = []
    duplicates = []
    
    for agent in agents:
        url = agent.get('url', '').lower().strip('/')
        
        # Check for invalid URLs (containing spaces)
        if not is_valid_url(agent.get('url', '')):
            duplicates.append({
                'firstName': agent.get('firstName', ''),
                'url': agent.get('url', ''),
                'reason': 'invalid_url'
            })
            continue
            
        # Check for duplicates using URL as key
        if url in seen_urls:
            duplicates.append({
                'firstName': agent.get('firstName', ''),
                'url': agent.get('url', ''),
                'reason': 'duplicate'
            })
            continue
                
        seen_urls[url] = agent
        valid_agents.append(agent)
    
    return valid_agents, duplicates

def merge_agent_data(agents: List[Dict], users: List[Dict]) -> List[Dict]:
    """
    Merge agent data with user data based on firstName field.
    
    Args:
        agents: List of agent dictionaries from property_agents.jsonl
        users: List of user dictionaries from pro-mls-user.users.json
        
    Returns:
        List of merged dictionaries containing only matching records
    """
    # Create a lookup dictionary for users
    user_lookup = {user.get('firstName', '').strip(): user for user in users if user.get('firstName')}
    
    merged_data = []
    for agent in agents:
        first_name = agent.get('firstName', '').strip()
        if first_name in user_lookup:
            user = user_lookup[first_name]
            user_id = user.get('_id', {}).get('$oid')
            
            merged_record = {
                'firstName': first_name,
                'url': agent['url'],
                'owner': {'$oid': user_id} if user_id else None,
                'superAgent': {'$oid': user_id} if user_id else None,
                'email': user.get('email'),
                'phone': user.get('contact')
            }
            merged_data.append(merged_record)
    
    return merged_data

def write_jsonl_file(data: List[Dict], file_path: str) -> None:
    """
    Write data to a JSONL file.
    
    Args:
        data: List of dictionaries to write
        file_path: Path to the output JSONL file
    """
    with open(file_path, 'w', encoding='utf-8') as f:
        for record in data:
            f.write(json.dumps(record, ensure_ascii=False) + '\n')

def write_deleted_records(data: List[Dict], file_path: str) -> None:
    """
    Write deleted records to a text file.
    
    Args:
        data: List of deleted record dictionaries
        file_path: Path to the output text file
    """
    with open(file_path, 'w', encoding='utf-8') as f:
        f.write("Deleted Records:\n\n")
        for record in data:
            f.write(f"FirstName: {record['firstName']}\n")
            f.write(f"URL: {record['url']}\n")
            f.write(f"Reason: {record['reason']}\n")
            f.write("-" * 50 + "\n")

def main():
    """Main function to execute the merge process."""
    # Read input files
    agents = read_jsonl_file('property_agents.jsonl')
    users = read_json_file('pro-mls-user.users.json')
    
    # Find duplicates and invalid URLs
    valid_agents, deleted_records = find_duplicates_and_invalid_urls(agents)
    
    # Merge data
    merged_data = merge_agent_data(valid_agents, users)
    
    # Write output files
    write_jsonl_file(merged_data, 'property_agents_merged.jsonl')
    write_deleted_records(deleted_records, 'deleted.txt')
    
    # Print statistics
    print(f"Original records: {len(agents)}")
    print(f"Valid records after duplicate/invalid removal: {len(valid_agents)}")
    print(f"Records deleted: {len(deleted_records)}")
    print(f"Final merged records: {len(merged_data)}")
    print(f"Records removed due to no matching user: {len(valid_agents) - len(merged_data)}")

if __name__ == "__main__":
    main()