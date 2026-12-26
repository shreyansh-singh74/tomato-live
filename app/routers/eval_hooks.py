import secrets
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.db import get_db
from app.errors import AppError
from app.models import Restaurant, Rider, User, UserRole
from app.schemas import EvalActorsRequest, EvalActorsResponse, EvalRiderActor, EvalSimpleActor
from app.security import create_access_token, hash_password

router = APIRouter(prefix="/api/eval", tags=["eval"])
DbDep = Annotated[AsyncSession, Depends(get_db)]


@router.post("/actors", response_model=EvalActorsResponse, status_code=status.HTTP_201_CREATED)
async def create_eval_actors(payload: EvalActorsRequest, db: DbDep) -> EvalActorsResponse:
    """Create isolated riders, restaurants, and customers for automated evaluation."""
    settings = get_settings()
    if not settings.enable_eval_hooks:
        raise AppError(
            code="NOT_FOUND",
            message="Evaluation hooks are disabled in this environment",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    batch_tag = uuid.uuid4().hex[:8]
    # Hash once per batch so creating hundreds of actors stays sub-second.
    shared_hash = hash_password(secrets.token_urlsafe(16))

    users: list[User] = []
    riders: list[Rider] = []
    restaurants: list[Restaurant] = []
    rider_users: list[tuple[User, Rider]] = []
    rest_users: list[tuple[User, Restaurant]] = []
    customer_users: list[User] = []

    for i in range(payload.riders):
        u_id = str(uuid.uuid4())
        r_id = str(uuid.uuid4())
        user = User(
            id=u_id,
            email=f"eval-rider-{batch_tag}-{i}@tomato.local",
            password_hash=shared_hash,
            role=UserRole.RIDER.value,
            name=f"Eval Rider {i + 1}",
        )
        rider = Rider(
            id=r_id,
            user_id=u_id,
            name=user.name,
            capacity=payload.rider_capacity,
            active_orders=0,
            is_online=False,
        )
        users.append(user)
        riders.append(rider)
        rider_users.append((user, rider))

    for i in range(payload.restaurants):
        u_id = str(uuid.uuid4())
        rest_id = str(uuid.uuid4())
        user = User(
            id=u_id,
            email=f"eval-rest-{batch_tag}-{i}@tomato.local",
            password_hash=shared_hash,
            role=UserRole.RESTAURANT.value,
            name=f"Eval Kitchen {i + 1}",
        )
        restaurant = Restaurant(
            id=rest_id,
            owner_user_id=u_id,
            name=user.name,
            lat=payload.near.lat,
            lng=payload.near.lng,
        )
        users.append(user)
        restaurants.append(restaurant)
        rest_users.append((user, restaurant))

    for i in range(payload.customers):
        u_id = str(uuid.uuid4())
        user = User(
            id=u_id,
            email=f"eval-cust-{batch_tag}-{i}@tomato.local",
            password_hash=shared_hash,
            role=UserRole.CUSTOMER.value,
            name=f"Eval Customer {i + 1}",
        )
        users.append(user)
        customer_users.append(user)

    db.add_all(users)
    await db.flush()
    if riders:
        db.add_all(riders)
    if restaurants:
        db.add_all(restaurants)
    await db.commit()

    return EvalActorsResponse(
        riders=[
            EvalRiderActor(
                id=rider.id,
                capacity=rider.capacity,
                token=create_access_token(
                    user_id=user.id,
                    role=UserRole.RIDER,
                    email=user.email,
                    rider_id=rider.id,
                ),
            )
            for user, rider in rider_users
        ],
        restaurants=[
            EvalSimpleActor(
                id=rest.id,
                token=create_access_token(
                    user_id=user.id,
                    role=UserRole.RESTAURANT,
                    email=user.email,
                    restaurant_id=rest.id,
                ),
            )
            for user, rest in rest_users
        ],
        customers=[
            EvalSimpleActor(
                id=user.id,
                token=create_access_token(
                    user_id=user.id,
                    role=UserRole.CUSTOMER,
                    email=user.email,
                ),
            )
            for user in customer_users
        ],
    )
