# Quick Start Guide

## To Demo the Project:

1. Start Zookeeper (Tab 1)
```bash
   zookeeper-server-start /opt/homebrew/etc/kafka/zookeeper.properties
```

2. Start Kafka (Tab 2)
```bash
   kafka-server-start /opt/homebrew/etc/kafka/server.properties
```

3. Start PostgreSQL
```bash
   brew services start postgresql@15
```

4. Start Producer (Tab 4)
```bash
   cd ~/Desktop/crypto-realtime-pipeline
   source venv/bin/activate
   python src/producers/coinbase_producer.py
```

5. Start Consumer (Tab 5)
```bash
   cd ~/Desktop/crypto-realtime-pipeline
   source venv/bin/activate
   python src/consumers/stream_processor.py
```

6. Start Dashboard (Tab 6)
```bash
   cd ~/Desktop/crypto-realtime-pipeline
   source venv/bin/activate
   streamlit run dashboards/realtime_dashboard.py
```

Wait 30 seconds for data to flow, then open: http://localhost:8501

## To Stop Everything:
Press Ctrl+C in each terminal tab, starting from Tab 6 backwards.