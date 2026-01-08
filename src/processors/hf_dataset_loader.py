from typing import Iterator
from datetime import datetime
from datasets import load_dataset
from src.models.conversation import Conversation
from loguru import logger


class HFDatasetLoader:
    """Load conversations from HuggingFace lmsys/chatbot_arena_conversations"""
    
    def __init__(self, max_samples: int = None, user_only: bool = True):
        """
        Args:
            max_samples: Limit number of conversations (None = all 33K)
            user_only: If True, only yield user messages (not assistant responses)
        """
        self.max_samples = max_samples
        self.user_only = user_only
    
    def load_conversations(self) -> Iterator[Conversation]:
        """Load conversations from HuggingFace dataset"""
        logger.info("Loading lmsys/chatbot_arena_conversations from HuggingFace...")
        
        dataset = load_dataset("lmsys/chatbot_arena_conversations", split="train")
        
        count = 0
        for idx, row in enumerate(dataset):
            # Extract conversations from both models (conversation_a and conversation_b)
            for conv_key in ["conversation_a", "conversation_b"]:
                conversation = row.get(conv_key, [])
                
                for turn_idx, turn in enumerate(conversation):
                    role = turn.get("role", "user")
                    content = turn.get("content", "")
                    
                    # Skip assistant messages if user_only=True
                    if self.user_only and role != "user":
                        continue
                    
                    # Skip empty content
                    if not content or not content.strip():
                        continue
                    
                    try:
                        # Handle timestamp - tstamp is Unix timestamp in this dataset
                        tstamp = row.get('tstamp')
                        if tstamp:
                            timestamp = datetime.fromtimestamp(tstamp)
                        else:
                            timestamp = datetime.now()
                        
                        yield Conversation(
                            conversation_id=f"{row.get('question_id', idx)}_{conv_key}_{turn_idx}",
                            text=content,
                            timestamp=timestamp,
                            speaker=role
                        )
                        count += 1
                        
                        if self.max_samples and count >= self.max_samples:
                            logger.info(f"Reached max_samples limit: {self.max_samples}")
                            return
                            
                    except Exception as e:
                        logger.warning(f"Skipping malformed entry: {e}")
                        continue
        
        logger.info(f"Loaded {count} conversation turns from HuggingFace dataset")