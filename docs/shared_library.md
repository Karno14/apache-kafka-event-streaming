# Centralized Shared Library Implementation Guide

This guide explains how to implement a centralized shared library that can be used across multiple applications in your ecosystem.

## Benefits of a Shared Library

1. **Code Reusability**: Common functionality is implemented once and reused across projects
2. **Consistent Implementation**: Ensures consistent behavior across applications
3. **Easier Maintenance**: Bug fixes and improvements are automatically available to all projects
4. **Reduced Development Time**: Less code duplication means faster development

## Creating a Shared Library

### 1. Project Structure

Create a separate repository for your shared library with a structure like:

```
company-utils/
├── README.md
├── setup.py
├── requirements.txt
├── company_utils/
│   ├── __init__.py
│   ├── common/
│   │   ├── __init__.py
│   │   ├── helpers.py
│   │   └── validators.py
│   ├── database/
│   │   ├── __init__.py
│   │   ├── connection.py
│   │   └── queries.py
│   └── api/
│       ├── __init__.py
│       ├── client.py
│       └── exceptions.py
├── tests/
│   ├── __init__.py
│   ├── test_helpers.py
│   └── test_validators.py
└── docs/
    └── usage.md
```

### 2. Package Configuration

Create a `setup.py` file for your shared library:

```python
from setuptools import setup, find_packages

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    name="company-utils",
    version="1.0.0",
    author="Your Company",
    author_email="dev@company.com",
    description="Shared utilities for Company projects",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/company/company-utils",
    packages=find_packages(),
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
    python_requires=">=3.8",
    install_requires=[
        "requests>=2.25.0",
        "python-dotenv>=0.19.0",
    ],
    extras_require={
        "dev": [
            "pytest>=6.2.5",
            "pytest-cov>=2.12.0",
        ],
    },
)
```

### 3. Versioning Strategy

Use Semantic Versioning (SemVer):

- MAJOR version when you make incompatible API changes
- MINOR version when you add functionality in a backward compatible manner
- PATCH version when you make backward compatible bug fixes

Example versioning:
- 1.0.0 - Initial stable release
- 1.0.1 - Bug fix release
- 1.1.0 - New feature added, backward compatible
- 2.0.0 - Breaking changes introduced

## Distributing the Shared Library

### Option 1: PyPI (Recommended for Open Source)

1. Create an account on PyPI
2. Install build tools:
   ```bash
   pip install build twine
   ```
3. Build the package:
   ```bash
   python -m build
   ```
4. Upload to PyPI:
   ```bash
   python -m twine upload dist/*
   ```

### Option 2: Private Package Index

For private libraries, you can use:

1. **GitHub Packages**
2. **GitLab Package Registry**
3. **Private PyPI server**
4. **Direct installation from Git repository**

### Option 3: Direct Installation

Install directly from the Git repository:

```bash
pip install git+https://github.com/company/company-utils.git@v1.0.0
```

## Using the Shared Library in Projects

### 1. Installation

Add to your project's `requirements.txt`:

```txt
company-utils>=1.0.0,<2.0.0
```

Or install directly:

```bash
pip install company-utils
```

### 2. Usage

Import and use functions from the shared library:

```python
from company_utils.common.helpers import format_timestamp
from company_utils.database.connection import get_db_connection
from company_utils.api.client import APIClient

# Use the imported functions
timestamp = format_timestamp()
db_conn = get_db_connection()
api_client = APIClient()
```

### 3. Configuration

Shared libraries should be configurable through environment variables or configuration files:

```python
# In company_utils/common/config.py
import os

class Config:
    DATABASE_URL = os.getenv('DATABASE_URL', 'sqlite:///default.db')
    API_BASE_URL = os.getenv('API_BASE_URL', 'https://api.example.com')
    LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')
```

## Best Practices

### 1. API Design

- Keep APIs simple and focused
- Use clear, descriptive function and variable names
- Provide comprehensive docstrings
- Handle errors gracefully with custom exceptions

### 2. Backward Compatibility

- Avoid breaking changes in minor releases
- Deprecate functions before removing them
- Provide migration guides for breaking changes

### 3. Documentation

- Provide clear usage examples
- Document all public APIs
- Include installation and configuration instructions
- Maintain a changelog

### 4. Testing

- Write comprehensive unit tests
- Include integration tests for complex functionality
- Test across different Python versions
- Maintain high code coverage (>90%)

### 5. Security

- Regularly update dependencies
- Scan for vulnerabilities
- Follow security best practices
- Handle sensitive data appropriately

## Example Shared Library Structure

Here's an example of what a shared library might look like:

```python
# company_utils/common/helpers.py
import logging
from datetime import datetime
from typing import Any, Dict

def setup_logging(name: str, level: str = "INFO") -> logging.Logger:
    """Set up and return a logger with consistent formatting."""
    logger = logging.getLogger(name)
    logger.setLevel(level.upper())
    
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    
    return logger

def flatten_dict(d: Dict[str, Any], parent_key: str = '', sep: str = '_') -> Dict[str, Any]:
    """
    Flatten a nested dictionary.
    
    Args:
        d: Dictionary to flatten
        parent_key: Key for recursion
        sep: Separator for nested keys
        
    Returns:
        Flattened dictionary
    """
    items = []
    for k, v in d.items():
        new_key = f"{parent_key}{sep}{k}" if parent_key else k
        if isinstance(v, dict):
            items.extend(flatten_dict(v, new_key, sep=sep).items())
        else:
            items.append((new_key, v))
    return dict(items)
```

## Integration with This Boilerplate

This boilerplate is designed to work well with shared libraries:

1. The `src/` directory can be replaced with your shared library
2. Configuration management supports importing settings from shared libraries
3. The logging system can be extended with shared library components
4. The testing framework works with shared library testing patterns

To replace the local src package with a shared library:

1. Remove the local `src/` directory
2. Add your shared library to `requirements.txt`
3. Update import statements in your code
4. Configure the shared library as needed

Example:

```python
# Before (using local src)
from src.utils.helpers import setup_logging

# After (using shared library)
from company_utils.common.helpers import setup_logging
```

This approach allows you to maintain consistent functionality across all your projects while reducing code duplication and maintenance overhead.
