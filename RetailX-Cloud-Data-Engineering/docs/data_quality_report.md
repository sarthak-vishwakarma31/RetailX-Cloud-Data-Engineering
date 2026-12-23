# RetailX – Data Quality and Reconciliation Report

## 1. Objective

This report documents the data quality checks performed on the RetailX sales dataset and the reconciliation results from the cleaning pipeline.

## 2. Source Dataset

- Dataset: Sales
- Source records: 300,500
- Unique transaction IDs: 300,000

## 3. Data Quality Checks

The pipeline performs the following checks:

1. Duplicate transaction detection.
2. Conflicting duplicate identification.
3. Missing and invalid customer information checks.
4. Invalid quantity validation.
5. Invalid unit price validation.
6. Record quarantine and rejection.

## 4. Cleaning Results

| Category | Record Count |
|---|---:|
| Source records | 300,500 |
| Accepted records | 299,596 |
| Quarantined records | 411 |
| Rejected duplicate records | 493 |
| Total accounted records | 300,500 |

Reconciliation:

299,596 + 411 + 493 = 300,500

## 5. Analytical Validation

| Metric | Result |
|---|---:|
| Cleaned sales records | 299,596 |
| Unique transactions | 299,596 |
| Total quantity | 897,682 |
| Gross sales | 2,270,223,490.45 |
| Net sales | 2,145,287,259.96 |

## 6. Data Warehouse Validation

| Validation | Result |
|---|---:|
| Final fact table records | 299,596 |
| Product dimension records | 1,380 |
| Current product records | 1,200 |
| Historical product records | 180 |
| Customer dimension records | 12,000 |
| Store dimension records | 30 |

## 7. Incident Response

The current pipeline includes duplicate detection, invalid-record quarantine and reconciliation.

The S3-to-Lambda-to-Step Functions automation has been tested successfully.

However, a complete incident checkpoint involving a newly supplied schema variation, preservation of committed data during a failed rerun and safe retry has not yet been demonstrated.

## 8. Conclusion

The sales cleaning process accounts for all 300,500 source records and produces 299,596 accepted records. Quarantine and duplicate rejection help prevent invalid records from entering the analytical dataset.