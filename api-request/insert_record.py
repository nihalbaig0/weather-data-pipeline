from api_request import mock_fetch_data, fetch_data
import os
import psycopg2

def connect_to_db():
    """Connect to Postgres. Uses DB_HOST/DB_PORT when set (e.g. in Docker: db:5432)."""
    host = os.environ.get("DB_HOST", "localhost")
    port = int(os.environ.get("DB_PORT", "5000"))
    try:
        conn = psycopg2.connect(
            host=host,
            port=port,
            database="db",
            user="db_user",
            password="db_password"
        )
        return conn
    except psycopg2.Error as e:
        print(f"Error connecting to the database: {e}")
        return None

def create_table(con):
    print("creating table if not exist")
    try:
        # Initialize the cursor to perform database operations
        cursor = con.cursor()
        
        # Execute SQL to create schema and table
        cursor.execute("""
            CREATE SCHEMA IF NOT EXISTS dev;
            
            CREATE TABLE IF NOT EXISTS dev.raw_weather_data (
                ID SERIAL PRIMARY KEY,
                city TEXT,
                temperature FLOAT,
                weather_descriptions TEXT,
                wind_speed FLOAT,
                time TIMESTAMP,
                inserted_at TIMESTAMP DEFAULT NOW(),
                UTC_offset TEXT
            );
        """)
        
        # Commit the changes to the database
        con.commit()
        print("table was created")
        
    except psycopg2.Error as e:
        print(f"failed to create table {e}")
        raise e


def insert_records(con, data):
    print("inserting weather data into the database")
    try:
        # Initialize the cursor to perform operations
        cursor = con.cursor()

        # Simplify data extraction based on API response structure
        weather = data['current']
        location = data['location']

        # Execute the SQL insertion
        # 'inserted_at' is set to 'now' within the SQL values [1]
        cursor.execute("""
            INSERT INTO dev.raw_weather_data (
                city, 
                temperature, 
                weather_descriptions, 
                wind_speed, 
                time, 
                inserted_at, 
                UTC_offset
            ) VALUES (%s, %s, %s, %s, %s, 'now', %s)
        """, (
            location['name'],                  # city
            weather['temperature'],           # temperature
            weather['weather_descriptions'][0] if weather['weather_descriptions'] else None,  # weather_descriptions
            weather['wind_speed'],            # wind_speed
            location['localtime'],            # time (API uses 'localtime')
            location['utc_offset']            # UTC_offset
        ))

        # Commit the transaction to save changes
        con.commit()
        print("data successfully inserted")

    except psycopg2.Error as e:
        print(f"error inserting data into the database {e}")
        raise e

def main():
    conn = None
    try:
        data = fetch_data()
        conn = connect_to_db()
        if not conn:
            raise RuntimeError("Could not connect to the database")
        create_table(conn)
        insert_records(conn, data)
    except Exception as e:
        print(f"Error: {e}")
        raise e
    finally:
        if conn:
            conn.close()
        
