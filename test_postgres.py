import psycopg2

try:
    conn = psycopg2.connect(
        host="localhost",
        port=5433,
        database="cicd",
        user="user",
        password="password"
    )

    print("Connected Successfully!")

    conn.close()

except Exception as e:
    print(e)