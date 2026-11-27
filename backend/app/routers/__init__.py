"""业务路由汇总：所有模块共用一套资源路由，流水线路由独立注册。

流水线路由必须排在/固定路径之前：`/api/pipeline/*` 里的固定路径
（如 `/api/pipeline/events`）不能被资源路由的 `/api/{module}/{entry_id}`
抢先匹配。
"""
from __future__ import annotations

from app.routers import pipeline_routes, resource

ROUTERS = [pipeline_routes, resource]