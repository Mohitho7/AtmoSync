FROM apache/superset:4.1.2

RUN pip install --no-cache-dir --retries 10 --timeout 120 \
    'psycopg2-binary>=2.9,<3' \
    'cryptography>=42,<43' \
    'snowflake-connector-python>=3.12,<4' \
    'snowflake-sqlalchemy>=1.7,<2' \
    && pip check
