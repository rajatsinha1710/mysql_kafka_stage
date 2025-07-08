#!/usr/bin/env python3
"""
Serial NDR Query Load Testing Script
====================================
This script tests the OptimizedNDRQueryUtil query with serial processing
Features:
- Reads NDR IDs from actual Kafka topic: source_multichannel_avro_deb3.multichannel.ndr_data
- Processes queries in batches of 100 NDR IDs
- No parallelism - pure serial execution
- Simple and straightforward testing
"""

import mysql.connector
import time
import statistics
import argparse
import json
from datetime import datetime
from typing import List, Dict, Any, Union, Optional
import sys

# Try to import Kafka dependencies, fallback gracefully if not available
try:
    from kafka import KafkaConsumer
    import avro.schema
    from avro.io import DatumReader, BinaryDecoder
    import io
    KAFKA_AVAILABLE = True
except ImportError:
    print("⚠️ Kafka dependencies not available. Install with: pip install kafka-python avro-python3")
    print("🔄 Will use database fallback method instead.")
    KAFKA_AVAILABLE = False

class SerialNDRQueryTester:
    def __init__(self, host='sr-core-slave-mi-02.chzqvcgjlwcl.ap-south-1.rds.amazonaws.com', user='rajat-bfrs02971', password='RqhD91A50tZF5CA', 
                 database='multichannel', port=3306, kafka_bootstrap_servers='internal-a01a7420dce764739aecf132fdd316d8-1810051101.ap-south-1.elb.amazonaws.com:9094'):
        self.host = host
        self.user = user
        self.password = password
        self.database = database
        self.port = port
        self.kafka_bootstrap_servers = kafka_bootstrap_servers
        self.results = []
        
    def get_connection(self):
        """Create a new database connection"""
        try:
            connection = mysql.connector.connect(
                host=self.host,
                user=self.user,
                password=self.password,
                database=self.database,
                port=self.port,
                autocommit=True
            )
            return connection
        except mysql.connector.Error as e:
            print(f"❌ Connection error: {e}")
            return None
    
    def get_ndr_ids_from_kafka_topic(self, limit: int = 1000) -> List[int]:
        """Get NDR IDs from the actual Kafka topic"""
        if not KAFKA_AVAILABLE:
            print("❌ Kafka dependencies not available. Using database fallback.")
            return self.get_ndr_ids_from_database(limit)
            
        try:
            print(f"🔍 Connecting to Kafka topic: source_multichannel_avro_deb3.multichannel.ndr_data")
            print(f"📡 Kafka servers: {self.kafka_bootstrap_servers}")
            
            # Create Kafka consumer
            consumer = KafkaConsumer(
                'source_multichannel_avro_deb3.multichannel.ndr_data',
                bootstrap_servers=self.kafka_bootstrap_servers,
                auto_offset_reset='earliest',
                enable_auto_commit=False,
                group_id='ndr_load_test_consumer',
                value_deserializer=lambda x: x  # Keep raw bytes for Avro decoding
            )
            
            ndr_ids = []
            message_count = 0
            
            print("📥 Reading Avro messages from Kafka topic...")
            
            # Read messages from the topic
            start_time = time.time()
            timeout_seconds = 30  # 30 second timeout
            max_messages = 1000  # Reduced from 10000 to 1000 for faster fallback
            
            for message in consumer:
                # Check timeout
                if time.time() - start_time > timeout_seconds:
                    print(f"⏰ Timeout reached ({timeout_seconds}s). Stopping Kafka read.")
                    break
                    
                # Check message limit
                if message_count >= max_messages:
                    print(f"📊 Reached maximum message limit ({max_messages}). Stopping Kafka read.")
                    break
                    
                try:
                    # Try to decode Avro message properly
                    # Skip the first 5 bytes (Avro magic bytes and schema ID)
                    if len(message.value) < 5:
                        print(f"⚠️ Message too short, skipping... (message #{message_count})")
                        message_count += 1
                        continue
                        
                    avro_data = message.value[5:]
                    
                    # Try multiple approaches to extract NDR ID
                    ndr_id = None
                    
                    # Approach 1: Try to decode as string and look for ID patterns
                    try:
                        raw_str = avro_data.decode('utf-8', errors='ignore')
                        import re
                        
                        # Look for various ID patterns
                        id_patterns = [
                            r'"id"\s*:\s*(\d+)',
                            r'"ndr_id"\s*:\s*(\d+)',
                            r'id["\']?\s*:\s*(\d+)',
                            r'ndr_id["\']?\s*:\s*(\d+)'
                        ]
                        
                        for pattern in id_patterns:
                            matches = re.findall(pattern, raw_str)
                            if matches:
                                ndr_id = int(matches[0])
                                break
                                
                    except UnicodeDecodeError:
                        pass
                    
                    # Approach 2: Try to extract from message key
                    if not ndr_id and message.key:
                        try:
                            key_str = message.key.decode('utf-8', errors='ignore')
                            import re
                            key_matches = re.findall(r'(\d+)', key_str)
                            if key_matches:
                                ndr_id = int(key_matches[0])
                        except (UnicodeDecodeError, ValueError, IndexError):
                            pass
                    
                    # Approach 3: Try to find numeric patterns in raw bytes
                    if not ndr_id:
                        try:
                            # Look for 4-byte integers in the data
                            for i in range(len(avro_data) - 3):
                                potential_id = int.from_bytes(avro_data[i:i+4], byteorder='big')
                                if 1000 <= potential_id <= 999999999:  # Reasonable ID range
                                    ndr_id = potential_id
                                    break
                        except (ValueError, IndexError):
                            pass
                    
                    if ndr_id:
                        if ndr_id not in ndr_ids:  # Avoid duplicates
                            ndr_ids.append(ndr_id)
                            print(f"✅ Found NDR ID: {ndr_id} in message #{message_count}")
                    else:
                        print(f"⚠️ No ID found in Avro message #{message_count}")
                    
                    message_count += 1
                    
                    # Stop when we have enough IDs
                    if len(ndr_ids) >= limit:
                        break
                        
                    # Progress indicator
                    if message_count % 100 == 0:
                        print(f"📊 Processed {message_count} messages, found {len(ndr_ids)} NDR IDs...")
                        
                except Exception as e:
                    print(f"⚠️ Error processing Avro message #{message_count}: {e}")
                    message_count += 1
                    continue
            
            consumer.close()
            
            print(f"✅ Successfully read {len(ndr_ids)} NDR IDs from Kafka topic")
            
            # If we found some IDs, return them
            if ndr_ids:
                return ndr_ids[:limit]
            else:
                print("🔄 No NDR IDs found in Kafka, falling back to database...")
                return self.get_ndr_ids_from_database(limit)
            
        except Exception as e:
            print(f"❌ Error reading from Kafka topic: {e}")
            print("🔄 Falling back to database method...")
            return self.get_ndr_ids_from_database(limit)
    
    def get_ndr_ids_from_database(self, limit: int = 1000) -> List[int]:
        """Fallback method to get NDR IDs from the database"""
        try:
            connection = self.get_connection()
            if not connection:
                return []
            
            cursor = connection.cursor()
            cursor.execute("SELECT id FROM ndr_data ORDER BY id LIMIT %s", (limit,))
            rows = cursor.fetchall()
            cursor.close()
            connection.close()
            
            result = []
            for row in rows:
                try:
                    row_list = list(row)
                    if row_list and row_list[0] is not None:
                        result.append(int(str(row_list[0])))
                except (ValueError, TypeError, IndexError):
                    continue
            return result
        except Exception as e:
            print(f"❌ Error getting NDR IDs from database: {e}")
            return []
    
    def build_optimized_ndr_query(self, ndr_ids: List[int]) -> str:
        """Build the OptimizedNDRQueryUtil query"""
        if not ndr_ids:
            return ""
        
        ndr_ids_list = ",".join(map(str, ndr_ids))
        schema = self.database
        
        return f"""
        SELECT 
            nd.id as ndr_id, 
            nd.shipment_id, 
            nd.status, 
            nd.awb_code, 
            nd.attempts, 
            nd.ndr_map_id, 
            nh.id as nh_id, 
            nh.attempt, 
            nh.ndr_raised_at, 
            nh.action_by, 
            nh.action, 
            nh.action_created_at, 
            nh.source, 
            nsm.status_id as latest_shiprocket_status_id, 
            s.status as shipments_status, 
            s.awb_assign_date, 
            s.sr_courier_id, 
            s.courier, 
            s.company_id, 
            s.shipped_date, 
            s.order_id, 
            s.awb as shipment_awb, 
            CASE WHEN mor.payment_method = 'prepaid' THEN 0 
            WHEN mor.payment_method = 'cod' THEN 1 
            ELSE NULL END as payment_method, 
            CASE WHEN mc.mode = 0 THEN 'surface' 
            WHEN mc.mode = 1 THEN 'air' 
            ELSE 'na' END as mode, 
            awr.zone 
        FROM {schema}.ndr_data nd 
        LEFT JOIN {schema}.ndr_history nh ON nd.id = nh.ndr_id 
        LEFT JOIN {schema}.ndr_status_mapping nsm ON nh.ndr_map_id = nsm.id 
        LEFT JOIN {schema}.shipments s ON nd.shipment_id = s.id 
        LEFT JOIN {schema}.orders mor ON s.order_id = mor.id 
        LEFT JOIN {schema}.couriers mc ON s.sr_courier_id = mc.id 
        LEFT JOIN {schema}.awbs aw ON s.id = aw.shipment_id AND s.awb = aw.awb_code 
        LEFT JOIN {schema}.awb_rates awr ON awr.awb_code = s.awb AND awr.awb_id = aw.id 
        WHERE nd.id IN ({ndr_ids_list})
        """
    
    def execute_optimized_query(self, ndr_ids: List[int], batch_number: int) -> Dict[str, Any]:
        """Execute the OptimizedNDRQueryUtil query and return timing information"""
        start_time = time.time()
        connection = None
        result = {
            'batch_number': batch_number,
            'ndr_ids': ndr_ids,
            'ndr_count': len(ndr_ids),
            'start_time': start_time,
            'end_time': None,
            'duration': None,
            'success': False,
            'error': None,
            'rows_returned': 0
        }
        
        try:
            connection = self.get_connection()
            if not connection:
                result['error'] = "Failed to establish connection"
                return result
            
            query = self.build_optimized_ndr_query(ndr_ids)
            if not query:
                result['error'] = "Failed to build query"
                return result
            
            cursor = connection.cursor()
            cursor.execute(query)
            
            rows = cursor.fetchall()
            result['rows_returned'] = len(rows)
            
            cursor.close()
            result['success'] = True
            
        except mysql.connector.Error as e:
            result['error'] = str(e)
        except Exception as e:
            result['error'] = str(e)
        finally:
            if connection:
                connection.close()
        
        result['end_time'] = time.time()
        result['duration'] = result['end_time'] - result['start_time']
        
        return result
    
    def create_batches(self, items: List[int], batch_size: int) -> List[List[int]]:
        """Create batches of specified size"""
        batches = []
        for i in range(0, len(items), batch_size):
            batch = items[i:i + batch_size]
            batches.append(batch)
        return batches
    
    def run_serial_test(self, total_ndr_ids: int = 1000, batch_size: int = 100) -> Dict[str, Any]:
        """Run serial load test with batches of NDR IDs"""
        print(f"🚀 Starting Serial NDR Query Load Test")
        print(f"📋 Total NDR IDs: {total_ndr_ids}, Batch Size: {batch_size}")
        
        # Get NDR IDs from Kafka topic
        print("🔍 Getting NDR IDs from Kafka topic: source_multichannel_avro_deb3.multichannel.ndr_data")
        all_ndr_ids = self.get_ndr_ids_from_kafka_topic(total_ndr_ids)
        
        if not all_ndr_ids:
            print("❌ No NDR IDs found for testing")
            return {}
        
        print(f"✅ Found {len(all_ndr_ids)} NDR IDs for testing")
        
        # Create batches
        batches = self.create_batches(all_ndr_ids, batch_size)
        print(f"📦 Created {len(batches)} batches")
        
        # Process batches serially
        start_time = time.time()
        
        for i, batch in enumerate(batches, 1):
            print(f"🔄 Processing Batch {i}/{len(batches)} with {len(batch)} NDR IDs...")
            result = self.execute_optimized_query(batch, i)
            self.results.append(result)
            
            if result['success']:
                print(f"✅ Batch {i} completed in {result['duration']:.4f}s - {result['rows_returned']} rows returned")
            else:
                print(f"❌ Batch {i} failed: {result['error']}")
            
            # Small delay between batches
            time.sleep(0.1)
        
        end_time = time.time()
        total_duration = end_time - start_time
        
        # Calculate statistics
        successful_results = [r for r in self.results if r['success']]
        failed_results = [r for r in self.results if not r['success']]
        
        # Initialize stats with default values
        stats = {
            'total_batches': len(self.results),
            'successful_batches': len(successful_results),
            'failed_batches': len(failed_results),
            'success_rate': len(successful_results) / len(self.results) * 100 if self.results else 0,
            'total_duration': total_duration,
            'batches_per_second': len(successful_results) / total_duration if total_duration > 0 else 0,
            'avg_duration': 0,
            'min_duration': 0,
            'max_duration': 0,
            'median_duration': 0,
            'std_duration': 0,
            'avg_rows_returned': 0,
            'total_rows_returned': 0,
            'batch_size': batch_size,
            'total_ndr_ids_processed': 0
        }
        
        if successful_results:
            durations = [r['duration'] for r in successful_results]
            rows_returned = [r['rows_returned'] for r in successful_results]
            
            stats.update({
                'avg_duration': statistics.mean(durations),
                'min_duration': min(durations),
                'max_duration': max(durations),
                'median_duration': statistics.median(durations),
                'std_duration': statistics.stdev(durations) if len(durations) > 1 else 0,
                'avg_rows_returned': statistics.mean(rows_returned) if rows_returned else 0,
                'total_rows_returned': sum(rows_returned),
                'total_ndr_ids_processed': sum(len(r['ndr_ids']) for r in successful_results)
            })
        
        return stats
    
    def print_stats(self, stats: Dict[str, Any]):
        """Print formatted statistics"""
        print("\n" + "="*70)
        print("📊 SERIAL NDR QUERY LOAD TEST RESULTS")
        print("="*70)
        
        print(f"Batch Size: {stats['batch_size']}")
        print(f"Total Batches: {stats['total_batches']}")
        print(f"Successful: {stats['successful_batches']}")
        print(f"Failed: {stats['failed_batches']}")
        print(f"Success Rate: {stats['success_rate']:.2f}%")
        print(f"Total Duration: {stats['total_duration']:.2f}s")
        print(f"Batches/Second: {stats['batches_per_second']:.2f}")
        print(f"Total NDR IDs Processed: {stats['total_ndr_ids_processed']}")
        print(f"Total Rows Returned: {stats['total_rows_returned']}")
        print(f"Average Rows per Batch: {stats['avg_rows_returned']:.1f}")
        print(f"Average Duration: {stats['avg_duration']:.4f}s")
        print(f"Min Duration: {stats['min_duration']:.4f}s")
        print(f"Max Duration: {stats['max_duration']:.4f}s")
        print(f"Median Duration: {stats['median_duration']:.4f}s")
        print(f"Std Deviation: {stats['std_duration']:.4f}s")
        print("="*70)
    
    def save_results(self, filename: Optional[str] = None):
        """Save test results to JSON file"""
        if not filename:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"serial_ndr_query_results_{timestamp}.json"
        
        data = {
            'timestamp': datetime.now().isoformat(),
            'database': self.database,
            'host': self.host,
            'query_type': 'SerialOptimizedNDRQueryUtil',
            'kafka_topic_simulated': 'source_multichannel_avro_deb3.multichannel.ndr_data',
            'results': self.results
        }
        
        with open(filename, 'w') as f:
            json.dump(data, f, indent=2, default=str)
        
        print(f"💾 Results saved to: {filename}")

def main():
    parser = argparse.ArgumentParser(description='Serial NDR Query Load Testing')
    parser.add_argument('--host', default='sr-core-slave-mi-02.chzqvcgjlwcl.ap-south-1.rds.amazonaws.com', help='Database host')
    parser.add_argument('--user', default='rajat-bfrs02971', help='Database user')
    parser.add_argument('--password', default='RqhD91A50tZF5CA', help='Database password')
    parser.add_argument('--database', default='multichannel', help='Database name')
    parser.add_argument('--port', type=int, default=3306, help='Database port')
    parser.add_argument('--kafka-servers', default='internal-a01a7420dce764739aecf132fdd316d8-1810051101.ap-south-1.elb.amazonaws.com:9094', help='Kafka bootstrap servers')
    parser.add_argument('--total-ndr-ids', type=int, default=1000, help='Total NDR IDs to process')
    parser.add_argument('--batch-size', type=int, default=100, help='NDR IDs per batch')
    parser.add_argument('--save-results', action='store_true', help='Save results to JSON file')
    
    args = parser.parse_args()
    
    # Create tester
    tester = SerialNDRQueryTester(
        host=args.host,
        user=args.user,
        password=args.password,
        database=args.database,
        port=args.port,
        kafka_bootstrap_servers=args.kafka_servers
    )
    
    try:
        print("🎯 Starting Serial NDR Query Load Test")
        print("="*70)
        print("📋 Configuration:")
        print(f"   Database: {args.database}")
        print(f"   Kafka Topic: source_multichannel_avro_deb3.multichannel.ndr_data")
        print(f"   Kafka Servers: {args.kafka_servers}")
        print(f"   Total NDR IDs: {args.total_ndr_ids}")
        print(f"   Batch Size: {args.batch_size}")
        print(f"   Processing: Serial (no parallelism)")
        print("="*70)
        
        stats = tester.run_serial_test(args.total_ndr_ids, args.batch_size)
        tester.print_stats(stats)
        
        if args.save_results:
            tester.save_results()
            
    except KeyboardInterrupt:
        print("\n🛑 Test interrupted by user")
    except Exception as e:
        print(f"❌ Test failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main() 