# src/data_generation/seed_database.py

import psycopg2
from faker import Faker
import random

# --- Configuration ---
DB_NAME = "ecommerce"
DB_USER = "admin"
DB_PASSWORD = "password"
DB_HOST = "localhost"
DB_PORT = "5432"

NUM_USERS = 100
NUM_CATEGORIES = 10
NUM_PRODUCTS = 200

# Initialize Faker
fake = Faker()

def get_db_connection():
    """Establishes a connection to the PostgreSQL database."""
    try:
        conn = psycopg2.connect(
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            host=DB_HOST,
            port=DB_PORT
        )
        print("✅ Database connection successful!")
        return conn
    except psycopg2.OperationalError as e:
        print(f"❌ Could not connect to the database: {e}")
        return None

def setup_database(conn):
    """Drops existing tables and creates a new schema."""
    with conn.cursor() as cur:
        # Drop tables if they exist to start fresh
        cur.execute("DROP TABLE IF EXISTS products, categories, users CASCADE;")
        print("🧹 Dropped existing tables.")

        # Create Categories table
        cur.execute("""
            CREATE TABLE categories (
                category_id SERIAL PRIMARY KEY,
                category_name VARCHAR(255) NOT NULL
            );
        """)

        # Create Users table
        cur.execute("""
            CREATE TABLE users (
                user_id SERIAL PRIMARY KEY,
                username VARCHAR(100) NOT NULL,
                email VARCHAR(255) UNIQUE NOT NULL,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
            );
        """)

        # Create Products table
        cur.execute("""
            CREATE TABLE products (
                product_id SERIAL PRIMARY KEY,
                product_name VARCHAR(255) NOT NULL,
                category_id INT NOT NULL,
                price DECIMAL(10, 2) NOT NULL,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (category_id) REFERENCES categories(category_id)
            );
        """)
        print("🏗️ Created new tables: users, categories, products.")
    conn.commit()


def insert_fake_data(conn):
    """Inserts generated fake data into the database."""
    with conn.cursor() as cur:
        # --- Insert Categories ---
        categories = []
        for _ in range(NUM_CATEGORIES):
            categories.append((fake.word().capitalize(),))
        cur.executemany("INSERT INTO categories (category_name) VALUES (%s);", categories)
        print(f" populated {NUM_CATEGORIES} categories.")

        # --- Insert Users ---
        users = []
        for _ in range(NUM_USERS):
            users.append((fake.user_name(), fake.email()))
        cur.executemany("INSERT INTO users (username, email) VALUES (%s, %s);", users)
        print(f" populated {NUM_USERS} users.")

        # --- Insert Products ---
        products = []
        # Get category IDs to ensure valid foreign keys
        cur.execute("SELECT category_id FROM categories;")
        category_ids = [row[0] for row in cur.fetchall()]
        
        for _ in range(NUM_PRODUCTS):
            products.append((
                fake.ecommerce_name(),
                random.choice(category_ids),
                round(random.uniform(5.0, 500.0), 2)
            ))
        cur.executemany("""
            INSERT INTO products (product_name, category_id, price) 
            VALUES (%s, %s, %s);
        """, products)
        print(f" populated {NUM_PRODUCTS} products.")
        
    conn.commit()


if __name__ == "__main__":
    connection = get_db_connection()
    if connection:
        try:
            setup_database(connection)
            insert_fake_data(connection)
            print("\n🎉 Database seeding complete!")
        finally:
            connection.close()
            print("🔌 Database connection closed.")