# InsureSight Python Ingestion

This module supports ingestion utilities for the InsureSight platform.

## Architecture

MySQL → Azure Data Factory → ADLS Gen2

## Responsibilities

- Source connectivity and extraction support
- ADLS landing-zone operations
- File validation
- Ingestion metadata and logging
- Configuration through environment variables

ADF handles scheduled full and incremental batch ingestion.
Python utilities support ingestion tasks that require custom logic.