"""
Configuration management module.
Loads different configurations based on the environment.

# Now you can import CONFIG from settings.py anywhere
from config.settings import CONFIG
"""
import os
import yaml
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()


CONFIG = None  # Global variable

def set_config(config_dict):
    global CONFIG
    CONFIG = config_dict

def load_config(script_dir):
    """
    Load configuration based on the current environment.
    
    Returns:
        dict: Configuration dictionary for the current environment.
    """
    environment = os.getenv('ENVIRONMENT', 'dev')
    YAML_FILE_NAME = os.getenv('YAML_FILE_NAME', 'arif')
    
    print(f"Loading configuration for environment: {environment} (Developer: {YAML_FILE_NAME})")
    
    # Determine the config file path based on environment
    if environment == 'prod':
        config_file = 'config/config/prod.yaml'
    else:
        config_file = os.path.join(script_dir, f'config/config/{YAML_FILE_NAME}')
        # if environment.startswith('dev_'):
        #     config_file = os.path.join(script_dir, f'config/config/{YAML_FILE_NAME}')
        # else:
        #     config_file = os.path.join(script_dir, 'config/config/local.yaml')
    
    # Load YAML configuration
    with open(config_file, 'r') as f:
        CONFIG = yaml.safe_load(f)
    
    # Add environment variables to config (they take precedence)
    CONFIG['ENVIRONMENT'] = environment
    CONFIG['YAML_FILE_NAME'] = YAML_FILE_NAME
    CONFIG['LOG_LEVEL'] = os.getenv('LOG_LEVEL', CONFIG.get('LOG_LEVEL', 'DEBUG'))
    CONFIG['LOG_FILE_PATH'] = os.getenv('LOG_FILE_PATH', CONFIG.get('LOG_FILE_PATH', 'logs/app.log'))
    CONFIG['APP_NAME'] = os.getenv('APP_NAME', CONFIG.get('APP_NAME', 'Python Boilerplate'))
    CONFIG['APP_VERSION'] = os.getenv('APP_VERSION', CONFIG.get('APP_VERSION', '1.0.0'))
    # Add DB config from environment
    CONFIG['DB_HOST'] = os.getenv('DB_HOST', CONFIG.get('DB_HOST', '127.0.0.1'))
    CONFIG['DB_PORT'] = int(os.getenv('DB_PORT', CONFIG.get('DB_PORT', 5432)))
    CONFIG['DB_NAME'] = os.getenv('DB_NAME', CONFIG.get('DB_NAME', 'your_db'))
    CONFIG['DB_USER'] = os.getenv('DB_USER', CONFIG.get('DB_USER', 'your_user'))
    CONFIG['DB_PASSWORD'] = os.getenv('DB_PASSWORD', CONFIG.get('DB_PASSWORD', 'your_password'))

    # Add Postgres (Docker) config from environment
    CONFIG['DB_HOST_POST'] = os.getenv('DB_HOST_POST', CONFIG.get('DB_HOST_POST', '127.0.0.1'))
    CONFIG['DB_PORT_POST'] = int(os.getenv('DB_PORT_POST', CONFIG.get('DB_PORT_POST', 5432)))
    CONFIG['DB_NAME_POST'] = os.getenv('DB_NAME_POST', CONFIG.get('DB_NAME_POST', 'belajar_db'))
    CONFIG['DB_USER_POST'] = os.getenv('DB_USER_POST', CONFIG.get('DB_USER_POST', 'postgres'))
    raw_pg_pass = CONFIG.get('DB_PASSWORD_POST', '')
    if isinstance(raw_pg_pass, str) and raw_pg_pass.startswith('${') and raw_pg_pass.endswith('}'):
        raw_pg_pass = os.getenv(raw_pg_pass[2:-1], '')
    CONFIG['DB_PASSWORD_POST'] = os.getenv('DB_PASSWORD_POST', raw_pg_pass)

    # Add Kafka config overrides from environment
    kafka_cfg = CONFIG.setdefault('KAFKA', {})
    kafka_cfg['BOOTSTRAP_SERVERS'] = os.getenv(
        'KAFKA_BOOTSTRAP_SERVERS', kafka_cfg.get('BOOTSTRAP_SERVERS', 'localhost:9094')
    )
    kafka_cfg['TOPIC'] = os.getenv('KAFKA_TOPIC', kafka_cfg.get('TOPIC', 'bronze.transactions'))
    kafka_cfg['GROUP_ID'] = os.getenv(
        'KAFKA_GROUP_ID', kafka_cfg.get('GROUP_ID', 'datamart-transactions-etl-group')
    )

    # Add Kafka Connect (Debezium) config overrides from environment
    kc_cfg = CONFIG.setdefault('KAFKA_CONNECT', {})
    kc_cfg['URL'] = os.getenv('KAFKA_CONNECT_URL', kc_cfg.get('URL', 'http://localhost:8083'))
    kc_cfg['TOPIC'] = os.getenv(
        'KAFKA_CONNECT_TOPIC', kc_cfg.get('TOPIC', 'pgserver.bronze.transactions')
    )
    kc_cfg['GROUP_ID'] = os.getenv(
        'KAFKA_CONNECT_GROUP_ID',
        kc_cfg.get('GROUP_ID', 'datamart-debezium-transactions-group'),
    )

    return CONFIG

# Export global config variable


