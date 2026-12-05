# Jupyter Notebook Workflow

This boilerplate is designed to support a smooth workflow from exploratory data analysis in Jupyter Notebooks to production-ready Python code.

## Directory Structure

```
notebooks/
├── exploration.ipynb    # Main exploration notebook
├── data_analysis.ipynb   # Data analysis notebook
└── experiments/          # Directory for experimental notebooks
```

## Workflow Process

### 1. Exploration Phase

Start by creating a notebook in the `notebooks/` directory for your exploratory work:

1. Load and explore data
2. Test different algorithms or approaches
3. Visualize results
4. Document findings

### 2. Migration to Production Code

Once you've developed working logic in your notebook, migrate it to production:

1. Identify core logic that should be moved to `src/`
2. Create appropriate `.py` files in `src/`
3. Add proper error handling and logging
4. Add unit tests in `tests/`
5. Remove exploratory code and visualizations
6. Ensure code follows PEP 8 standards

### 3. Example Migration

**In notebook:**
```python
# Exploratory code
data = pd.read_csv('data.csv')
result = data.groupby('category').sum()
print(result)
```

**In src/data_processing.py:**
```python
import pandas as pd
import logging

def process_data(file_path):
    """
    Process data from a CSV file.
    
    Args:
        file_path (str): Path to the CSV file.
        
    Returns:
        pd.DataFrame: Processed data.
    """
    logger = logging.getLogger(__name__)
    try:
        logger.info(f"Processing data from {file_path}")
        data = pd.read_csv(file_path)
        result = data.groupby('category').sum()
        logger.info("Data processing completed successfully")
        return result
    except Exception as e:
        logger.error(f"Error processing data: {e}")
        raise
```

**In tests/test_data_processing.py:**
```python
import pytest
from src.data_processing import process_data

def test_process_data():
    """Test data processing function."""
    # Test implementation
    pass
```

## Best Practices

1. **Keep notebooks clean**: Remove unnecessary cells and outputs before committing
2. **Document your process**: Use markdown cells to explain your approach
3. **Use relative imports**: Add the src directory to sys.path for importing modules
4. **Version control**: Commit notebooks regularly with meaningful commit messages
5. **Don't commit large outputs**: Clear notebook outputs before committing if they're large

## Running Notebooks

To start Jupyter Notebook:

```bash
# Activate virtual environment
source venv/bin/activate  # On Linux/Mac
# or
venv\Scripts\activate     # On Windows

# Start Jupyter
jupyter notebook
```

## Converting Notebooks to Scripts

To convert a notebook to a Python script:

```bash
jupyter nbconvert --to script notebooks/main.ipynb
```

This can be helpful for initial conversion, but remember to clean up and refactor the code for production use.