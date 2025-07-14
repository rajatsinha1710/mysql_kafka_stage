# NDR Query Test Cases Documentation

## Overview
This document outlines all test cases for validating the `OptimizedNDRQueryUtil` against the SQL script logic from `SR_SP_REAL_TIME_NDR_PROC.sql`.

## Test Case 1: Data Structure Validation

### Purpose
Validates that the `Map<Long, List<Map<String, Object>>>` structure correctly groups multiple NDR history records per NDR ID.

### SQL Logic Reference
```sql
-- From SQL script: LEFT JOIN with ndr_history
LEFT JOIN ndr_history nh ON nd.id = nh.ndr_id
```

### Expected Behavior
- One NDR ID → Multiple history records
- All records for same NDR ID share same base data (shipment_id, status, etc.)
- Structure matches SQL query result exactly

### Validation Criteria
✅ **PASS**: Java structure matches SQL structure
- Same number of NDR IDs
- Same number of records per NDR ID
- Same data grouping

❌ **FAIL**: Structure mismatch
- Different record counts
- Missing or extra NDR IDs
- Incorrect grouping

---

## Test Case 2: SRNDR20 Logic Validation

### Purpose
Validates the complex SRNDR20 filtering logic that determines which records to include/exclude.

### SQL Logic Reference
```sql
-- From SQL script: SRNDR20 filtering
CASE WHEN b.status_id = 'SRNDR20' THEN 1 ELSE 0 END as is_SRNDR20,
COUNT(*) OVER(PARTITION BY ndr_id, attempt) as count_rows,
SUM(CASE WHEN b.status_id = 'SRNDR20' THEN 1 ELSE 0 END) OVER(PARTITION BY ndr_id, attempt) as total_SRNDR20
WHERE (is_SRNDR20 = 0) OR (is_SRNDR20 = 1 AND count_rows = total_SRNDR20)
```

### Expected Behavior
- Records with `is_SRNDR20 = 0` → Always included
- Records with `is_SRNDR20 = 1` → Only included if ALL records in that attempt are SRNDR20
- Complex filtering logic matches SQL exactly

### Validation Criteria
✅ **PASS**: SRNDR20 logic matches SQL
- Same filtering results
- Same count calculations
- Same inclusion/exclusion logic

❌ **FAIL**: SRNDR20 logic mismatch
- Different filtering results
- Incorrect count calculations
- Wrong inclusion/exclusion decisions

---

## Test Case 3: Attempt-wise Processing

### Purpose
Validates the attempt-wise processing logic for 1st, 2nd, and 3rd attempts with max/min functions.

### SQL Logic Reference
```sql
-- From SQL script: Attempt-wise processing
max(CASE WHEN attempt = 1 THEN id END) AS FIRST_NDR_ATTEMPT,
max(CASE WHEN attempt = 2 and count_rows != total_SRNDR20 THEN id else null END) AS SECOND_NDR_ATTEMPT,
max(CASE WHEN attempt = 3 and count_rows != total_SRNDR20 THEN id else null END) AS THIRD_NDR_ATTEMPT
```

### Expected Behavior
- **Attempt 1**: Always get max ID (unfiltered)
- **Attempt 2**: Get max ID only if not all records are SRNDR20
- **Attempt 3**: Get max ID only if not all records are SRNDR20
- Timestamp processing with max/min functions

### Validation Criteria
✅ **PASS**: Attempt processing matches SQL
- Correct max/min logic for each attempt
- Proper filtering for attempts 2 and 3
- Correct timestamp processing

❌ **FAIL**: Attempt processing mismatch
- Wrong max/min logic
- Incorrect filtering
- Wrong timestamp processing

---

## Test Case 4: Buyer Positive Requests

### Purpose
Validates buyer positive request logic (ACTION_BY = 2, ACTION = 're-attempt').

### SQL Logic Reference
```sql
-- From SQL script: Buyer positive requests
SELECT ndr_id, attempt, max(id) bpr_id 
FROM ndr_history 
WHERE ACTION_BY = 2 AND ACTION = 're-attempt'
GROUP BY all;

MAX(CASE WHEN a.attempt = 1 THEN a.action_created_at END) AS FIRST_BUYER_POSITIVE_REQUEST,
MAX(CASE WHEN a.attempt = 2 THEN a.action_created_at END) AS SECOND_BUYER_POSITIVE_REQUEST,
MAX(CASE WHEN a.attempt = 3 THEN a.action_created_at END) AS THIRD_BUYER_POSITIVE_REQUEST
```

### Expected Behavior
- Filter for `ACTION_BY = 2` (buyer actions)
- Filter for `ACTION = 're-attempt'`
- Get max timestamps per attempt
- Include source information

### Validation Criteria
✅ **PASS**: Buyer logic matches SQL
- Correct filtering (ACTION_BY = 2, ACTION = 're-attempt')
- Correct max timestamp logic
- Correct source handling

❌ **FAIL**: Buyer logic mismatch
- Wrong filtering criteria
- Incorrect max logic
- Missing source information

---

## Test Case 5: Seller Reattempts

### Purpose
Validates seller reattempt logic (ACTION_BY = 1, ACTION = 're-attempt').

### SQL Logic Reference
```sql
-- From SQL script: Seller reattempts
MIN(CASE WHEN NH.ACTION='re-attempt' AND NH.ACTION_BY=1 THEN ACTION_CREATED_AT ELSE NULL END) AS FIRST_SELLER_REATTEMPT_REQUEST,
MAX(CASE WHEN NH.ACTION='re-attempt' AND NH.ACTION_BY=1 THEN ACTION_CREATED_AT ELSE NULL END) AS LATEST_SELLER_REATTEMPT_REQUEST
```

### Expected Behavior
- Filter for `ACTION_BY = 1` (seller actions)
- Filter for `ACTION = 're-attempt'`
- Get min and max timestamps across all attempts
- No attempt-wise grouping

### Validation Criteria
✅ **PASS**: Seller logic matches SQL
- Correct filtering (ACTION_BY = 1, ACTION = 're-attempt')
- Correct min/max timestamp logic
- No attempt-wise grouping

❌ **FAIL**: Seller logic mismatch
- Wrong filtering criteria
- Incorrect min/max logic
- Wrong grouping approach

---

## Test Case 6: Faulty Data Detection

### Purpose
Validates detection and filtering of faulty data where multiple NDR IDs exist for same shipment ID.

### Business Rule
- One shipment ID should have only one NDR ID
- Multiple NDR IDs for same shipment = faulty data
- Should be detected and filtered out

### Expected Behavior
- Detect shipments with multiple NDR IDs
- Log warnings for faulty data
- Filter out all records for faulty shipments
- Continue processing valid data

### Validation Criteria
✅ **PASS**: Faulty data detection working
- Correctly identifies faulty shipments
- Logs appropriate warnings
- Filters out faulty data
- Continues with valid data

❌ **FAIL**: Faulty data detection failed
- Doesn't detect faulty data
- Doesn't filter properly
- Stops processing
- No logging

---

## Test Case 7: Performance Test

### Purpose
Validates performance with larger datasets and ensures acceptable processing times.

### Expected Behavior
- Process 100+ NDR IDs efficiently
- Complete within reasonable time limits
- Handle larger batches without errors
- Maintain data quality at scale

### Validation Criteria
✅ **PASS**: Performance acceptable
- Processes 100+ NDR IDs in < 30 seconds
- No timeouts or errors
- Maintains data quality
- Scalable processing

❌ **FAIL**: Performance issues
- Takes too long (> 30 seconds)
- Timeouts or errors
- Data quality degradation
- Poor scalability

---

## Test Case 8: End-to-End Integration

### Purpose
Validates complete workflow from input NDR IDs to enriched output.

### Expected Behavior
- Accept NDR IDs as input
- Execute comprehensive SQL query
- Process all business logic
- Return enriched data structure
- Maintain data integrity throughout

### Validation Criteria
✅ **PASS**: End-to-end integration working
- Correct input processing
- Proper SQL execution
- All business logic applied
- Valid output structure
- Data integrity maintained

❌ **FAIL**: Integration issues
- Input processing errors
- SQL execution failures
- Missing business logic
- Invalid output structure
- Data integrity issues

---

## How to Run Tests

### Run All Tests
```bash
java -cp target/classes com.shiprocket.flink.test.TestRunner
```

### Run Specific Test
```java
// In your main method
NDRQueryTester.runSpecificTest("datastructure");
NDRQueryTester.runSpecificTest("srndr20");
NDRQueryTester.runSpecificTest("attempts");
// etc.
```

### Expected Output
```
🧪 NDR Query Test Runner Starting...
=========================================
🚀 Starting NDR Query Test Suite
==================================
Testing Data Structure...
  ✓ Data structure matches between Java and SQL
✅ Test Case 1: Data Structure Validation - PASSED
Testing SRNDR20 Logic...
  ✓ SRNDR20 logic matches between Java and SQL
✅ Test Case 2: SRNDR20 Logic Validation - PASSED
...
📊 TEST RESULTS SUMMARY
Total Tests: 8
Passed: 8 ✅
Failed: 0 ❌
Success Rate: 100%
🎉 ALL TESTS PASSED! Your implementation matches SQL logic perfectly.
```

## Troubleshooting

### Common Issues

1. **Database Connection Issues**
   - Ensure test database is accessible
   - Check connection credentials
   - Verify database schema exists

2. **Test Data Issues**
   - Ensure test data is properly inserted
   - Check data relationships
   - Verify foreign key constraints

3. **Logic Mismatches**
   - Compare Java logic with SQL logic
   - Check filtering conditions
   - Verify aggregation functions

4. **Performance Issues**
   - Check batch sizes
   - Monitor database performance
   - Review query optimization

### Debug Mode
Enable debug logging to see detailed processing:
```properties
logging.level.com.shiprocket.flink.util=DEBUG
``` 