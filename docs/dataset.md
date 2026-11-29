# Dataset

The planned data source is the Fraud Detection Handbook's simulated credit
card transaction dataset. The simulator produces customer and terminal
activity and injects fraud using rules involving high transaction amounts,
compromised terminals, and compromised customers. Benchmark performance
will describe the simulation and its fraud rules.

- [Raw dataset repository](https://github.com/Fraud-Detection-Handbook/simulated-data-raw)
- [Handbook simulator and schema](https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_3_GettingStarted/SimulatedDataset.html)

## Documented fields

| Field | Meaning |
| --- | --- |
| `TRANSACTION_ID` | Transaction identifier |
| `TX_DATETIME` | Transaction event timestamp |
| `CUSTOMER_ID`, `TERMINAL_ID` | Simulated customer and terminal identifiers |
| `TX_AMOUNT` | Transaction amount |
| `TX_TIME_SECONDS`, `TX_TIME_DAYS` | Time offsets from the start of the simulation |
| `TX_FRAUD` | Binary fraud target |
| `TX_FRAUD_SCENARIO` | Simulator scenario identifier, excluded from model inputs |

## Validation and evaluation considerations

- When acquiring the data, record the upstream Git revision and validate the
  documented schema, date coverage, identifier uniqueness, and label values.
- Use event time for chronological splits and point-in-time features.
  Define and record a label availability assumption before modeling.
- Store local dataset files under the ignored `data/` directory.

Dataset acquisition and validation are pending.
