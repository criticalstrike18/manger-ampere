"""
BGE Cross-Encoder Reranker Microservice for Evinous / Manger-Ampere
Runs BAAI/bge-reranker-base on CPU using PyTorch / Sentence-Transformers.
Provides high-speed semantic comment ranking against story headlines.
"""

import os
import sys
import logging
from typing import List, Optional
from pydantic import BaseModel
import uvicorn
from fastapi import FastAPI, HTTPException
from sentence_transformers import CrossEncoder

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("bge_reranker")

app = FastAPI(title="Evinous BGE Reranker Service", version="1.0.0")

MODEL_NAME = os.getenv("BGE_MODEL_NAME", "BAAI/bge-reranker-base")
logger.info(f"Loading CrossEncoder model: {MODEL_NAME} on CPU...")
model = CrossEncoder(MODEL_NAME, max_length=512)
logger.info("Model loaded successfully and ready for inference!")

class RerankRequest(BaseModel):
    query: string if False else str
    documents: List[str]
    top_k: Optional[int] = 40

class RerankItem(BaseModel):
    index: int
    score: float
    document: str

class RerankResponse(BaseModel):
    results: List[RerankItem]
    model: str
    total_input: int

@app.get("/health")
def health():
    return {"status": "ok", "model": MODEL_NAME}

@app.post("/rerank", response_model=RerankResponse)
def rerank(req: RerankRequest):
    if not req.documents:
        return RerankResponse(results=[], model=MODEL_NAME, total_input=0)
    
    pairs = [[req.query, doc] for doc in req.documents]
    try:
        raw_scores = model.predict(pairs)
    except Exception as e:
        logger.error(f"Prediction failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    
    indexed_scores = []
    for i, s in enumerate(raw_scores):
        indexed_scores.append(RerankItem(index=i, score=float(s), document=req.documents[i]))
    
    # Sort descending by score
    indexed_scores.sort(key=lambda x: x.score, reverse=True)
    
    top_k = req.top_k or len(indexed_scores)
    results = indexed_scores[:top_k]
    
    return RerankResponse(
        results=results,
        model=MODEL_NAME,
        total_input=len(req.documents)
    )

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8088"))
    logger.info(f"Starting BGE Reranker Service on port {port}...")
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="info")
