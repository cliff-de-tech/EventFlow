"""
EventFlow Subscriptions API Router

Endpoints for managing event subscriptions.
"""

from typing import Any
from uuid import UUID

from fastapi import APIRouter, HTTPException, status
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
import structlog

from eventflow.api.dependencies import DatabaseSession, Pagination
from eventflow.api.schemas import (
    CreateSubscriptionRequest,
    SubscriptionListResponse,
    SubscriptionResponse,
)
from eventflow.models import Subscription

logger = structlog.get_logger()

router = APIRouter(prefix="/subscriptions", tags=["Subscriptions"])


@router.post(
    "",
    response_model=SubscriptionResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create subscription",
    description="Create a new event subscription.",
)
async def create_subscription(
    request: CreateSubscriptionRequest,
    db: DatabaseSession,
) -> SubscriptionResponse:
    """
    Create a new event subscription.
    
    Subscriptions define which events a consumer is interested in
    and how they should be delivered.
    """
    # Check for duplicate name
    existing = await db.scalar(
        select(Subscription).where(Subscription.name == request.name)
    )
    if existing:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Subscription '{request.name}' already exists",
        )
    
    subscription = Subscription(
        name=request.name,
        consumer_group=request.consumer_group,
        event_types=request.event_types,
        sources=request.sources,
        webhook_url=request.webhook_url,
        filter_expression=request.filter_expression,
        is_active=True,
    )
    
    db.add(subscription)
    await db.commit()
    await db.refresh(subscription)
    
    logger.info(
        "Created subscription",
        name=request.name,
        consumer_group=request.consumer_group,
    )
    
    return SubscriptionResponse(
        id=subscription.id,
        name=subscription.name,
        consumer_group=subscription.consumer_group,
        event_types=subscription.event_types,
        sources=subscription.sources,
        webhook_url=subscription.webhook_url,
        is_active=subscription.is_active,
        created_at=subscription.created_at,
        updated_at=subscription.updated_at,
    )


@router.get(
    "",
    response_model=SubscriptionListResponse,
    summary="List subscriptions",
    description="List all event subscriptions.",
)
async def list_subscriptions(
    db: DatabaseSession,
    pagination: Pagination,
    consumer_group: str | None = None,
    is_active: bool | None = None,
) -> SubscriptionListResponse:
    """List event subscriptions with optional filtering."""
    query = select(Subscription)
    count_query = select(func.count(Subscription.id))
    
    if consumer_group:
        query = query.where(Subscription.consumer_group == consumer_group)
        count_query = count_query.where(Subscription.consumer_group == consumer_group)
    
    if is_active is not None:
        query = query.where(Subscription.is_active == is_active)
        count_query = count_query.where(Subscription.is_active == is_active)
    
    total = await db.scalar(count_query) or 0
    
    query = query.order_by(Subscription.created_at.desc())
    query = query.offset(pagination.offset).limit(pagination.limit)
    
    result = await db.execute(query)
    subscriptions = result.scalars().all()
    
    return SubscriptionListResponse(
        total=total,
        subscriptions=[
            SubscriptionResponse(
                id=s.id,
                name=s.name,
                consumer_group=s.consumer_group,
                event_types=s.event_types,
                sources=s.sources,
                webhook_url=s.webhook_url,
                is_active=s.is_active,
                created_at=s.created_at,
                updated_at=s.updated_at,
            )
            for s in subscriptions
        ],
    )


@router.get(
    "/{subscription_id}",
    response_model=SubscriptionResponse,
    summary="Get subscription",
    description="Get details of a specific subscription.",
)
async def get_subscription(
    subscription_id: UUID,
    db: DatabaseSession,
) -> SubscriptionResponse:
    """Get a specific subscription by ID."""
    query = select(Subscription).where(Subscription.id == subscription_id)
    result = await db.execute(query)
    subscription = result.scalar_one_or_none()
    
    if not subscription:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Subscription {subscription_id} not found",
        )
    
    return SubscriptionResponse(
        id=subscription.id,
        name=subscription.name,
        consumer_group=subscription.consumer_group,
        event_types=subscription.event_types,
        sources=subscription.sources,
        webhook_url=subscription.webhook_url,
        is_active=subscription.is_active,
        created_at=subscription.created_at,
        updated_at=subscription.updated_at,
    )


@router.patch(
    "/{subscription_id}/activate",
    summary="Activate subscription",
    description="Activate a paused subscription.",
)
async def activate_subscription(
    subscription_id: UUID,
    db: DatabaseSession,
) -> dict[str, Any]:
    """Activate a subscription."""
    stmt = (
        update(Subscription)
        .where(Subscription.id == subscription_id)
        .values(is_active=True)
    )
    
    result = await db.execute(stmt)
    await db.commit()
    
    if result.rowcount == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Subscription {subscription_id} not found",
        )
    
    logger.info("Activated subscription", subscription_id=str(subscription_id))
    
    return {"status": "activated", "subscription_id": str(subscription_id)}


@router.patch(
    "/{subscription_id}/deactivate",
    summary="Deactivate subscription",
    description="Pause a subscription.",
)
async def deactivate_subscription(
    subscription_id: UUID,
    db: DatabaseSession,
) -> dict[str, Any]:
    """Deactivate a subscription."""
    stmt = (
        update(Subscription)
        .where(Subscription.id == subscription_id)
        .values(is_active=False)
    )
    
    result = await db.execute(stmt)
    await db.commit()
    
    if result.rowcount == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Subscription {subscription_id} not found",
        )
    
    logger.info("Deactivated subscription", subscription_id=str(subscription_id))
    
    return {"status": "deactivated", "subscription_id": str(subscription_id)}


@router.delete(
    "/{subscription_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete subscription",
    description="Delete a subscription.",
)
async def delete_subscription(
    subscription_id: UUID,
    db: DatabaseSession,
) -> None:
    """Delete a subscription."""
    query = select(Subscription).where(Subscription.id == subscription_id)
    result = await db.execute(query)
    subscription = result.scalar_one_or_none()
    
    if not subscription:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Subscription {subscription_id} not found",
        )
    
    await db.delete(subscription)
    await db.commit()
    
    logger.info("Deleted subscription", subscription_id=str(subscription_id))
