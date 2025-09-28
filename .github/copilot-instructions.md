# AI Agent Instructions for Automotive Tool Suite

This is a multi-tool automotive data analysis suite focused on CAN bus data, DBC files, and vehicle diagnostics. The system processes automotive log files and manages data through a PostgreSQL database.

## Core Architecture

### Data Flow
1. Input files (`.asc`, `.blf`, `.dbc`, etc.) → Parsers → PostgreSQL Database
2. GUI modules (`gui_*.py`) provide user interfaces for each tool
3. Core logic in parser modules (`*_parser.py`) handle file processing
4. Database operations centralized in `utils_db.py`

### Key Components
- `src/core/can/`: Core CAN message handling and abstractions 
- `src/database/`: Database models and operations
- `gui_*.py`: Individual tool GUIs (modular design)
- `*_parser.py`: Specialized parsers for different file formats

## Critical Workflows

### Database Configuration
```python
# Default connection parameters
host = "localhost"
port = "5432"
db = "postgres"
user = "postgres"
password = "admin"
```

### Data Processing Pipeline
1. Parse input files using appropriate parser (see `can_parser.py`, `dbc_parser.py`, etc.)
2. Transform data into standard format (using Pandas DataFrames)
3. Upload to PostgreSQL using SQLAlchemy (`utils_db.py`)

## Project Conventions

### Parser Pattern
```python
def main(file_path):
    # 1. Parse raw file
    # 2. Transform to DataFrame 
    # 3. Return [(DataFrame, table_name), ...]
```

### File Processing
- Large file handling (>700MB) is restricted for CAN logs
- File naming conventions enforced in `utils_db.extract_name()`
- Temporary CSVs cleaned up after database upload

### Database Tables
- Tables created in "FcaData" schema
- Table names derived from input filenames (lowercase, no spaces)
- Timestamps standardized to PostgreSQL format

## Integration Points

### PostgreSQL
- Uses SQLAlchemy ORM 
- Tables auto-created if missing
- Stored procedures in dedicated schema
- Session management handled by `stored_proc.py`

### External Tools
- WeasyPrint/GTK3 for PDF generation
- PyInstaller for executable building
- can-utils for CAN log processing

## Common Patterns

### Error Handling
```python
try:
    # Database operations
    if ps_connection:
        cursor.close()
        ps_connection.close()
except (Exception, psycopg2.DatabaseError) as error:
    print("Error while connecting to PostgreSQL", error)
    return False
```

### DataFrame Processing
- Use `pd.concat()` for merging multiple files
- Apply `.fillna('-')` for consistent null handling
- Convert timestamps using `utils_sc` helpers

## Important Files
- `main.py`: Entry point and GUI orchestration
- `utils_db.py`: Core database operations
- `config/settings.py`: Configuration management
- `src/core/can/parser.py`: CAN message handling