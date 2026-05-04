from dotenv import load_dotenv
import os

load_dotenv()

print("✅ OpenAI:", "OK" if os.getenv("OPENAI_API_KEY") else "❌ MISSING")
print("✅ Pinecone API:", "OK" if os.getenv("PINECONE_API_KEY") else "❌ MISSING")
print("✅ Pinecone ENV:", os.getenv("PINECONE_ENV"))
print("✅ Working directory:", os.getcwd())