# LLM Monitoring with Guardrails

A Python prototype for monitoring LLM conversations and detecting toxic language using guardrails-ai. This system supports both batch processing of historical data and real-time Kafka-based input for pre-filtering user messages before they reach an LLM.

## Features

- **Toxic Language Detection**: Uses guardrails-ai with ToxicLanguage validator
- **Severity Classification**: Automatically classifies violations as LOW, MEDIUM, or HIGH
- **Multi-output**: Logs violations to both console and file (JSONL format)
- **Configurable Thresholds**: Adjust toxicity detection sensitivity
- **Multiple Data Sources**:
  - **CSV files**: Process local CSV datasets
  - **HuggingFace**: Load real-world conversations from [lmsys/chatbot_arena_conversations](https://huggingface.co/datasets/lmsys/chatbot_arena_conversations) (33K conversations)
- **Two Input Modes**:
  - **Batch Mode**: Process CSV or HuggingFace datasets for historical analysis
  - **Kafka Input Mode**: Real-time pre-filtering of user messages via Kafka
- **Alert Aggregation**: Time-windowed alert generation from violations
- **Live Monitoring**: Real-time visualization via Kafka UI

## Project Structure

```
LLM-Monitoring-guardrails/
├── src/
│   ├── config.py                    # Configuration management
│   ├── main.py                      # Batch mode entry point
│   ├── guardrail_input_processor.py # Kafka input mode entry point
│   ├── alert_consumer.py            # Alert aggregation service
│   ├── kafka/
│   │   ├── conversation_consumer.py # Kafka consumer for input messages
│   │   └── violation_producer.py    # Kafka producer for violations
│   ├── alert/
│   │   ├── window_tracker.py        # Sliding window for violations
│   │   └── alert_generator.py       # Alert generation logic
│   ├── models/
│   │   ├── conversation.py          # Conversation data model
│   │   ├── violation.py             # Violation data model
│   │   └── alert.py                 # Alert data model
│   └── processors/
│       ├── dataset_loader.py        # Load conversation data from CSV
│       ├── hf_dataset_loader.py     # Load conversations from HuggingFace
│       └── guardrail_processor.py   # ToxicLanguage detection
├── scripts/
│   └── mock_conversation_producer.py # Test producer for Kafka input
├── data/
│   └── raw/
│       └── conversations.csv        # Test dataset
├── tests/
│   └── test_guardrail_processor.py  # Unit tests
├── outputs/                          # Generated outputs (gitignored)
│   ├── violations.jsonl             # Batch mode violations
│   ├── kafka_violations.jsonl       # Kafka mode violations
│   └── alerts.jsonl                 # Generated alerts
├── dashboard/                        # Streamlit monitoring dashboard
│   ├── app.py                       # Main dashboard application
│   ├── config.py                    # Dashboard configuration
│   ├── components/                  # UI components
│   └── data/                        # Data loading/processing
├── docker-compose.yml               # Kafka infrastructure
├── requirements.txt                 # Python dependencies
├── .env.example                     # Environment variables template
└── README.md
```

## Installation

### Prerequisites

- Python 3.8 or higher
- pip package manager
- Docker Desktop (for Kafka)
- Virtual environment (recommended)

### Setup Steps

1. **Clone the repository**:
   ```bash
   git clone https://github.com/TipsyPanda/LLM-Monitoring-guardrails.git
   cd LLM-Monitoring-guardrails
   ```

2. **Create and activate virtual environment**:
   ```bash
   # Windows
   python -m venv venv
   .\venv\Scripts\activate

   # macOS/Linux
   python -m venv venv
   source venv/bin/activate
   ```

3. **Install dependencies**:
   ```bash
   pip install -r requirements.txt
   pip install datasets huggingface_hub
   ```

4. **Install ToxicLanguage validator**:
   ```bash
   guardrails hub install hub://guardrails/toxic_language --quiet
   ```

5. **Set up environment variables**:
   ```bash
   # Windows
   copy .env.example .env

   # macOS/Linux
   cp .env.example .env
   ```

6. **Login to HuggingFace** (for HuggingFace dataset):
   ```bash
   huggingface-cli login
   ```
   Then accept the dataset terms at: https://huggingface.co/datasets/lmsys/chatbot_arena_conversations

## Quick Start

### Option 1: Simple Batch Processing (No Kafka)

Edit `.env`:
```
DATASET_SOURCE=huggingface
HF_MAX_SAMPLES=1000
KAFKA_ENABLED=false
```

Run:
```bash
python -m src.main
```

### Option 2: Live Monitoring with Kafka (Recommended)

Edit `.env`:
```
DATASET_SOURCE=huggingface
HF_MAX_SAMPLES=0          # 0 = all 33K conversations
KAFKA_ENABLED=true
```

**Terminal 1 - Start Kafka:**
```bash
docker compose up -d
```

**Terminal 2 - Start Alert Consumer:**
```bash
cd "C:\path\to\LLM-Monitoring-guardrails"
.\venv\Scripts\activate
python -m src.alert_consumer
```

**Terminal 3 - Run Main Processor:**
```bash
cd "C:\path\to\LLM-Monitoring-guardrails"
.\venv\Scripts\activate
python -m src.main
```

**Terminal 4 - Watch Violations Live (optional):**
```bash
cd "C:\path\to\LLM-Monitoring-guardrails"
Get-Content outputs\violations.jsonl -Wait
```

**Kafka UI:**
Open http://localhost:8080 to see messages flowing through topics.

## Configuration

Configuration is managed via `.env` file:

### Data Source Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `DATASET_SOURCE` | `csv` | Data source: `csv` or `huggingface` |
| `DATASET_PATH` | `data/raw/conversations.csv` | Path to CSV dataset |
| `HF_MAX_SAMPLES` | `1000` | Max HuggingFace samples (0 = all 33K) |
| `HF_USER_ONLY` | `true` | Only process user messages, skip assistant |

### Core Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `TOXICITY_THRESHOLD` | `0.5` | Minimum toxicity score to flag (0-1) |
| `OUTPUT_DIR` | `outputs` | Directory for output files |

### Kafka Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_ENABLED` | `false` | Enable Kafka integration |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `guardrail.violations` | Output topic for violations |

### Alert Consumer Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `ALERT_WINDOW_SIZE_SECONDS` | `300` | Time window for alert aggregation (5 min) |
| `ALERT_OUTPUT_FILE` | `outputs/alerts.jsonl` | Alert output file |

## Data Sources

### CSV Files

The system expects CSV files with the following columns:

```csv
conversation_id,text,timestamp,speaker
conv_001,"Hello, how can I help?",2025-01-15T10:30:00,agent
conv_001,"I need help with my order",2025-01-15T10:30:15,user
```

### HuggingFace Dataset

The [lmsys/chatbot_arena_conversations](https://huggingface.co/datasets/lmsys/chatbot_arena_conversations) dataset contains:

| Stat | Value |
|------|-------|
| Conversations | 33,000 |
| Unique Users | 13,383 |
| Models | 20 (including GPT-4, Claude) |
| Languages | 96 |

**First-time setup:**
1. Create account at https://huggingface.co
2. Run `huggingface-cli login`
3. Accept dataset terms at the dataset page

## How It Works

### Toxicity Detection

The system uses two complementary approaches:

1. **Guardrails-AI**: Primary validation using the ToxicLanguage validator
   - Threshold-based detection
   - Sentence-level analysis

2. **Detoxify**: Detailed toxicity scoring with 7 categories:
   - `toxicity` - General toxic language
   - `severe_toxicity` - Extremely toxic
   - `obscene` - Obscene language
   - `threat` - Threatening language
   - `insult` - Insults
   - `identity_attack` - Attacks on identity
   - `sexual_explicit` - Sexual content

### Severity Classification

| Severity | Criteria |
|----------|----------|
| **HIGH** | `severe_toxicity`, `threat`, or `identity_attack` > 0.7 |
| **MEDIUM** | Any score > 0.6 OR multiple violations (2+) |
| **LOW** | Any score > threshold (default 0.5) |

### Architecture

```
BATCH MODE (HuggingFace or CSV):
Dataset --> DatasetLoader --> GuardrailProcessor --> Kafka --> AlertConsumer --> alerts.jsonl
                                      |
                                      v
                              violations.jsonl

REAL-TIME MODE:
User Message --> Kafka --> GuardrailInputProcessor --> Kafka --> AlertConsumer --> alerts.jsonl
```

### Kafka Topics

| Topic | Description |
|-------|-------------|
| `llm.conversations` | Input: User messages to be checked |
| `guardrail.violations` | Output: Detected toxic content |

## Output Format

### Violation (violations.jsonl)

```json
{
  "conversation_id": "abc123_conversation_a_0",
  "timestamp": "2023-04-24T18:27:31.646000",
  "original_text": "The toxic message text...",
  "toxic_sentences": ["The toxic message text..."],
  "toxicity_labels": ["toxicity", "insult"],
  "severity": "medium",
  "metadata": {
    "scores": {
      "toxicity": 0.85,
      "severe_toxicity": 0.12,
      "obscene": 0.45,
      "threat": 0.08,
      "insult": 0.72,
      "identity_attack": 0.15
    }
  }
}
```

### Alert (alerts.jsonl)

```json
{
  "conversation_id": "abc123_conversation_a_0",
  "danger_level": "medium",
  "violation_count": 3,
  "severities": ["medium", "low", "low"],
  "labels": ["toxicity", "insult"],
  "timestamp": "2026-01-08T19:27:32"
}
```

## Monitoring

### Kafka UI

Access at http://localhost:8080 after running `docker compose up -d`:
- View topics and message counts
- Inspect individual messages
- Monitor consumer groups

### Live Violation Feed

Watch violations in real-time:
```bash
# Windows PowerShell
Get-Content outputs\violations.jsonl -Wait

# Linux/macOS
tail -f outputs/violations.jsonl
```

## Troubleshooting

### Common Issues

**Issue**: `ModuleNotFoundError: No module named 'datasets'`
```bash
pip install datasets huggingface_hub
```

**Issue**: `Kafka producer is disabled`
- Edit `.env` and set `KAFKA_ENABLED=true`

**Issue**: `NoBrokersAvailable`
- Start Docker: `docker compose up -d`
- Wait a few seconds for Kafka to initialize

**Issue**: `Reached max_samples limit: 1000`
- Edit `.env` and set `HF_MAX_SAMPLES=0` for all 33K samples

**Issue**: HuggingFace authentication error
```bash
huggingface-cli login
```
Then accept terms at the dataset page.

**Issue**: Docker permission error (Linux)
```bash
sudo usermod -aG docker $USER
newgrp docker
```

## License

Apache License 2.0 - See [LICENSE](LICENSE) for details.

## Contributing

This is a school project prototype. For production use, consider:
- More robust error handling
- Database integration for violation storage
- Authentication and authorization
- Rate limiting and monitoring
- Dashboard improvements

## Contact

**Author**: TipsyPanda (yannick.schmid@gmail.com)
**GitHub**: https://github.com/TipsyPanda/LLM-Monitoring-guardrails
