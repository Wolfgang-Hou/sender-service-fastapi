from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import List, Dict, Any
import os
import asyncio
import httpx

app = FastAPI()

# Internal LB 的內網 DNS 或 IP
# INTERNAL_LB_BASE = os.getenv("ILB_URL", "http://10.10.8.2")  # 你的 ILB VIP
INTERNAL_LB_BASE = "http://10.10.15.222"  # 單台 VM


# 控制單台 instance 同時發送的併發數
MAX_CONCURRENT_REQUESTS = 100
# 預設 timeout 10 分鐘 (600 秒)
DEFAULT_TIMEOUT = 600

# 每個 task_type 的自訂 timeout（秒）
TASK_TIMEOUTS = {
    "monthly-features": 60,       # 1 分鐘
    "monthly-products": 600,      # 10 分鐘
    "member-features": 180,       # 3 分鐘
    "product-features": 600       # 10 分鐘
}

# Pydantic 模型
class TaskPayload(BaseModel):
    task_type: str
    data: Dict[str, Any]

# Semaphore 控制併發數量
semaphore = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)

# 建立全域 AsyncClient，支援 session pool
client_limits = httpx.Limits(max_connections=MAX_CONCURRENT_REQUESTS, max_keepalive_connections=MAX_CONCURRENT_REQUESTS)
async_client = httpx.AsyncClient(limits=client_limits, timeout=httpx.Timeout(DEFAULT_TIMEOUT))

async def send_single_task(task: TaskPayload):
    # 根據 task_type 決定要打哪支 API
    if task.task_type == "monthly-features":
        worker_url = f"{INTERNAL_LB_BASE}/monthly-features"
    elif task.task_type == "monthly-products":
        worker_url = f"{INTERNAL_LB_BASE}/create_features"
    elif task.task_type == "member-features":
        worker_url = f"{INTERNAL_LB_BASE}/member-features"
    elif task.task_type == "product-features":
        worker_url = f"{INTERNAL_LB_BASE}/product-features"
    else:
        raise HTTPException(status_code=400, detail=f"未知的任務類型: {task.task_type}")

    # 取得 task_type 對應的 timeout
    timeout = TASK_TIMEOUTS.get(task.task_type, DEFAULT_TIMEOUT)

    async with semaphore:
        try:
            # asyncio.wait_for 控制整個 request 的最大執行時間
            resp = await asyncio.wait_for(
                async_client.post(worker_url, json=task.data),
                timeout=timeout
            )
            resp.raise_for_status()
            return {"status": "success", "response": resp.json()}
        except asyncio.TimeoutError:
            return {"status": "error", "message": f"task_type {task.task_type} timeout after {timeout} seconds"}
        except httpx.HTTPError as e:
            return {"status": "error", "message": f"HTTP error: {str(e)}"}

@app.post("/send-task-batch")
async def send_task_batch(tasks: List[TaskPayload]):
    """
    接收多個任務，並行發送到後端 VM
    """
    results = await asyncio.gather(
        *[send_single_task(task) for task in tasks],
        return_exceptions=True
    )

    # 將錯誤整理
    final_results = []
    for r in results:
        if isinstance(r, Exception):
            final_results.append({"status": "error", "message": str(r)})
        else:
            final_results.append(r)

    return {"tasks": final_results}

@app.get("/health")
async def health_check():
    return {"status": "ok"}

# Graceful shutdown 關閉 AsyncClient
@app.on_event("shutdown")
async def shutdown_event():
    await async_client.aclose()
