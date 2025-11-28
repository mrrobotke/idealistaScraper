import json
from bson import ObjectId
import re
import uuid

def is_uuid(value):
    """
    Check if a string is a UUID.
    
    Args:
        value (str): String to check
        
    Returns:
        bool: True if string is UUID format
    """
    try:
        uuid.UUID(value)
        return True
    except (ValueError, AttributeError):
        return False

def convert_uuid_to_mongo_id(value):
    """
    Convert UUID to MongoDB compatible ID format.
    
    Args:
        value (str): UUID string
        
    Returns:
        str: MongoDB compatible ID
    """
    if is_uuid(value):
        # Convert UUID to a 24-character hex string
        return uuid.UUID(value).hex[:24]
    return value

def clean_string(s):
    """
    Clean string to ensure valid UTF-8 and BSON compatibility.
    
    Args:
        s (str): Input string to clean
        
    Returns:
        str: Cleaned string
    """
    if not isinstance(s, str):
        return s
    
    # Remove or replace invalid UTF-8 characters
    s = s.encode('utf-8', errors='ignore').decode('utf-8')
    
    # Replace null bytes which are invalid in BSON
    s = s.replace('\x00', '')
    
    # Remove or replace other problematic characters
    s = re.sub(r'[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]', '', s)
    
    return s

def clean_dict(d):
    """
    Recursively clean all string values in a dictionary.
    
    Args:
        d (dict): Dictionary to clean
        
    Returns:
        dict: Cleaned dictionary
    """
    if not isinstance(d, dict):
        return d
    
    cleaned = {}
    for k, v in d.items():
        if isinstance(v, dict):
            cleaned[k] = clean_dict(v)
        elif isinstance(v, list):
            cleaned[k] = [clean_dict(item) if isinstance(item, dict) else clean_string(item) for item in v]
        elif isinstance(v, str):
            cleaned[k] = clean_string(v)
        else:
            cleaned[k] = v
    return cleaned

def ensure_proper_id_format(value):
    """
    Ensure ID is in proper MongoDB ObjectID format.
    
    Args:
        value: ID value to convert
        
    Returns:
        dict: Properly formatted ObjectID
    """
    if isinstance(value, str):
        # Convert UUID format to MongoDB compatible format if needed
        converted_value = convert_uuid_to_mongo_id(value)
        return {"$oid": converted_value}
    elif isinstance(value, dict) and "$oid" in value:
        if is_uuid(value["$oid"]):
            value["$oid"] = convert_uuid_to_mongo_id(value["$oid"])
        return value
    return {"$oid": str(ObjectId())}

def ensure_pricing_structure(unit):
    """
    Ensure unit pricing structure has all required fields.
    
    Args:
        unit (dict): Unit data
        
    Returns:
        dict: Unit with complete pricing structure
    """
    if 'pricing' not in unit:
        unit['pricing'] = {}
    
    if 'sales' not in unit['pricing']:
        unit['pricing']['sales'] = {}
    
    sales = unit['pricing']['sales']
    
    # Add missing fields with default values if they don't exist
    default_fields = {
        '_id': ensure_proper_id_format(sales.get('_id', str(ObjectId()))),
        'salesTotalCommissionPercentage': sales.get('salesTotalCommissionPercentage', 0),
        'salesTotalCommission': sales.get('salesTotalCommission', 0),
        'salesListingAgentCommissionPercentage': sales.get('salesListingAgentCommissionPercentage', 0),
        'salesListingAgentCommission': sales.get('salesListingAgentCommission', 0),
        'salesSellingAgentCommissionPercentage': sales.get('salesSellingAgentCommissionPercentage', 0),
        'salesSellingAgentCommission': sales.get('salesSellingAgentCommission', 4),
        'communityFees': sales.get('communityFees', None),
        'IBIFees': sales.get('IBIFees', None),
        'price': sales.get('price', 0)
    }
    
    unit['pricing']['sales'].update(default_fields)
    return unit

def convert_file(input_path, output_path):
    """
    Convert UUID-based IDs to MongoDB ObjectID format and clean BSON issues.
    
    Args:
        input_path (str): Path to input JSONL file
        output_path (str): Path to output JSONL file
    """
    success_count = 0
    error_count = 0
    
    with open(input_path, 'r', encoding='utf-8', errors='ignore') as infile, \
         open(output_path, 'w', encoding='utf-8') as outfile:
        
        for line_number, line in enumerate(infile, 1):
            if not line.strip():
                continue
                
            try:
                data = json.loads(line.strip())
                
                # Clean the data
                data = clean_dict(data)
                
                # Convert main _id if it's not in proper format
                if '_id' in data and not isinstance(data['_id'], dict):
                    data['_id'] = ensure_proper_id_format(data['_id'])
                
                # Convert ownerDetails._id if present
                if 'ownerDetails' in data and '_id' in data['ownerDetails']:
                    if not isinstance(data['ownerDetails']['_id'], dict):
                        data['ownerDetails']['_id'] = ensure_proper_id_format(data['ownerDetails']['_id'])
                
                # Process units
                if 'units' in data:
                    data['units'] = [ensure_pricing_structure(unit) for unit in data['units']]
                
                # Write the modified line
                outfile.write(json.dumps(data) + '\n')
                success_count += 1
                
            except (json.JSONDecodeError, UnicodeError) as e:
                error_count += 1
                print(f"Error processing line {line_number}: {str(e)}")
                continue
    
    print(f"\nConversion completed:")
    print(f"Successfully processed records: {success_count}")
    print(f"Failed records: {error_count}")
    print(f"Total records processed: {success_count + error_count}")

# Usage
input_file = 'output/propli_rental_properties.jsonl'
output_file = 'output/propli_rental_properties_converted.jsonl'
convert_file(input_file, output_file)