# ESG Financial Analysis Pipeline - Thesis Implementation

Real-time ESG streaming pipeline with Kafka, Pinecone vector storage, and financial analysis notebook. Developed for thesis on AI-driven financial analysis.

##  Project Structure

thesis_esg_pipeline/
├── docker-compose.yml # Kafka + Zookeeper stack
├── requirements.txt # Python dependencies
├── README.md # This file
├── .env.example # Environment template
├── consumer_to_pinecone.py # Kafka → Pinecone pipeline (core)
├── news_producer.py # ESG news scraper → Kafka
├── financial_analysis.ipynb # Analysis + visualization notebook
##  5-Minute Setup

### Prerequisites
- Python 3.9+
- Docker + Docker Compose
- [Pinecone account](https://app.pinecone.io) (free tier OK)

### Step 1: Install Dependencies
```bash
pip install -r requirements.txt

Step 2: Configure Environment
cp .env.example .env
# Edit .env with your Pinecone API key:
# PINECONE_API_KEY=pk-...

Step 3: Start Kafka Stack
docker-compose up -d

Step 4 start the three terminals

Terminal 1 - News Producer:
python news_producer.py

Terminal 2 - Consumer Pipeline:
python consumer_to_pinecone.py

Terminal 3 - Analysis Notebook:
jupyter notebook financial_analysis.ipynb

Expected output
News Producer:
📰 News producer started...
📰 sent news: 'Sustainable investing hits record...' from reuters.com

Consumer Pipeline:
✅ consumer_to_pinecone started...
✅ stored news: news::2026-01-03T18:30:00::a1b2c3d4

Pipeline Architecture

News Sources → news_producer.py → Kafka (esg_raw_data)
   ↓
Time Series → producers.py ───────┘
                            ↓
                consumer_to_pinecone.py
                            ↓
                       Pinecone Vectors
                            ↓
                 financial_analysis.ipynb

