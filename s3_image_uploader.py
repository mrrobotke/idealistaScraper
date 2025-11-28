import asyncio
import aiohttp
import aioboto3
import json
import os
from urllib.parse import urlparse
from typing import List, Dict, Optional
import logging
from pathlib import Path
from aiohttp.client import ClientTimeout
from boto3.s3.transfer import TransferConfig
import botocore.exceptions

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class S3ImageUploader:
    """
    Handles downloading images and uploading them to S3 bucket.
    
    Attributes:
        bucket_name (str): Name of the S3 bucket
        max_concurrency (int): Maximum number of concurrent operations
        session: aioboto3 session instance
        transfer_config: S3 transfer configuration for optimal upload
        progress_file (Path): Path to the progress tracking file
        semaphore (asyncio.Semaphore): Semaphore for controlling concurrency
    """
    
    def __init__(self, bucket_name: str, max_concurrency: int = 50):
        """
        Initialize the S3ImageUploader.
        
        Args:
            bucket_name (str): Name of the S3 bucket
            max_concurrency (int): Maximum number of concurrent operations
        """
        self.session = aioboto3.Session(
            aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
            aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),
            region_name=os.getenv('AWS_REGION')
        )
        self.transfer_config = TransferConfig(
            multipart_threshold=1024 * 1024 * 5,  # 5MB
            max_concurrency=max_concurrency,
            multipart_chunksize=1024 * 1024 * 5,  # 5MB
            use_threads=True
        )
        self.bucket_name = bucket_name
        self.max_concurrency = max_concurrency
        self.progress_file = Path("upload_progress.json")
        self.semaphore = asyncio.Semaphore(max_concurrency)

    def load_progress(self) -> int:
        """
        Load the progress from file.
        
        Returns:
            int: The last processed index
        """
        try:
            return json.loads(self.progress_file.read_text()).get('last_index', 0)
        except FileNotFoundError:
            return 0

    def save_progress(self, index: int) -> None:
        """
        Save the current progress to file.
        
        Args:
            index (int): Current processing index to save
        """
        self.progress_file.write_text(json.dumps({'last_index': index}))

    async def upload_image(
        self, 
        session: aiohttp.ClientSession,
        s3_client,
        property_id: str,
        image_url: str
    ) -> Optional[str]:
        """
        Download and upload a single image to S3 using streaming.
        
        Args:
            session (aiohttp.ClientSession): aiohttp client session
            s3_client: aioboto3 S3 client
            property_id (str): ID of the property
            image_url (str): URL of the image to download
        
        Returns:
            Optional[str]: S3 path of the uploaded image if successful, None otherwise
        """
        filename = os.path.basename(urlparse(image_url).path)
        s3_key = f"{property_id}/{filename}"

        try:
            async with session.get(image_url) as response:
                if response.status != 200:
                    logger.error(f"Failed to download {image_url}: HTTP {response.status}")
                    return None

                # Stream data directly to S3
                await s3_client.upload_fileobj(
                    Fileobj=response.content,
                    Bucket=self.bucket_name,
                    Key=s3_key,
                    Config=self.transfer_config,
                    ExtraArgs={'ContentType': 'image/jpeg'}
                )

            logger.info(f"Successfully uploaded {s3_key}")
            return s3_key

        except aiohttp.ClientError as e:
            logger.error(f"HTTP error for {image_url}: {str(e)}")
            return None
        except botocore.exceptions.BotoCoreError as e:
            logger.error(f"S3 error for {s3_key}: {str(e)}")
            return None
        except Exception as e:
            logger.error(f"Unexpected error for {image_url}: {str(e)}")
            return None

    async def process_property(
        self,
        session: aiohttp.ClientSession,
        s3_client,
        property_data: Dict
    ) -> List[str]:
        """
        Process all images for a single property.
        
        Args:
            session (aiohttp.ClientSession): aiohttp client session
            s3_client: aioboto3 S3 client
            property_data (Dict): Dictionary containing property information
        
        Returns:
            List[str]: List of successfully uploaded S3 paths
        """
        property_id = property_data['property_id']
        image_urls = property_data['image_urls']
        
        logger.info(f"Processing property {property_id} with {len(image_urls)} images")
        
        tasks = []
        for url in image_urls:
            task = asyncio.create_task(
                self.upload_image(session, s3_client, property_id, url)
            )
            tasks.append(task)
            # Control the concurrency
            if len(tasks) >= self.max_concurrency:
                await asyncio.wait(tasks)
                tasks = []

        if tasks:
            await asyncio.wait(tasks)
        
        # Collect results
        results = [task.result() for task in tasks if task.result() is not None]
        return results

    async def process_all_properties(self, jsonl_file: str, batch_size: int = 100) -> None:
        """
        Process all properties from the JSONL file in batches.
        
        Args:
            jsonl_file (str): Path to the JSONL file containing property data
            batch_size (int): Number of properties to process in each batch
        """
        start_index = self.load_progress()
        logger.info(f"Starting from index {start_index}")
        
        timeout = ClientTimeout(total=3600, connect=60, sock_connect=60, sock_read=60)
        connector = aiohttp.TCPConnector(
            limit=1000,  # Adjusted limit for higher concurrency
            ttl_dns_cache=300,
            use_dns_cache=True,
            limit_per_host=1000
        )
        
        async with aiohttp.ClientSession(
            connector=connector,
            timeout=timeout,
            raise_for_status=True
        ) as session:
            async with self.session.client('s3') as s3_client:
                with open(jsonl_file, 'r', encoding='utf-8') as f:
                    batch = []
                    for i, line in enumerate(f):
                        if i < start_index:
                            continue
                            
                        try:
                            property_data = json.loads(line)
                            batch.append(property_data)
                            
                            if len(batch) >= batch_size:
                                tasks = []
                                for prop_data in batch:
                                    async with self.semaphore:
                                        task = asyncio.create_task(
                                            self.process_property(session, s3_client, prop_data)
                                        )
                                        tasks.append(task)
                                await asyncio.gather(*tasks)
                                self.save_progress(i + 1)
                                logger.info(f"Completed batch up to property {i + 1}")
                                batch = []
                                
                        except json.JSONDecodeError:
                            logger.error(f"Error parsing JSON at line {i + 1}")
                            continue
                        except Exception as e:
                            logger.error(f"Error processing property at line {i + 1}: {str(e)}")
                            continue
                    
                    # Process remaining properties
                    if batch:
                        tasks = []
                        for prop_data in batch:
                            async with self.semaphore:
                                task = asyncio.create_task(
                                    self.process_property(session, s3_client, prop_data)
                                )
                                tasks.append(task)
                        await asyncio.gather(*tasks)

    async def main(self) -> None:
        """Main function to run the image upload process."""
        bucket_name = os.getenv('S3_BUCKET_NAME')
        if not bucket_name:
            raise ValueError("S3_BUCKET_NAME environment variable not set")
            
        try:
            await self.process_all_properties('output/image_urls.jsonl')
        except KeyboardInterrupt:
            logger.info("Process interrupted by user")
        except Exception as e:
            logger.error(f"Process failed: {str(e)}")

if __name__ == "__main__":
    uploader = S3ImageUploader(os.getenv('S3_BUCKET_NAME'))
    asyncio.run(uploader.main())
