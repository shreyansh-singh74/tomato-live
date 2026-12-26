from typing import Annotated

from fastapi import APIRouter, Depends, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.db import get_db
from app.errors import AppError
from app.models import Restaurant, Rider, User, UserRole
from app.schemas import AuthResponse, LoginRequest, RegisterRequest, UserProfile
from app.security import (
    CurrentUserDep,
    create_access_token,
    hash_password,
    verify_password,
)

router = APIRouter(prefix="/api/auth", tags=["auth"])
DbDep = Annotated[AsyncSession, Depends(get_db)]


@router.post("/register", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
async def register(payload: RegisterRequest, db: DbDep) -> AuthResponse:
    settings = get_settings()
    email = payload.email.strip().lower()
    if "@" not in email:
        raise AppError(
            code="INVALID_EMAIL",
            message="Please provide a valid email address",
            status_code=status.HTTP_400_BAD_REQUEST,
        )

    user = User(
        email=email,
        password_hash=hash_password(payload.password),
        role=payload.role.value,
        name=payload.name.strip(),
    )
    db.add(user)

    try:
        await db.flush()
    except IntegrityError as exc:
        await db.rollback()
        raise AppError(
            code="EMAIL_ALREADY_EXISTS",
            message="An account with this email already exists",
            status_code=status.HTTP_409_CONFLICT,
        ) from exc

    rider_id: str | None = None
    restaurant_id: str | None = None

    if payload.role == UserRole.RIDER:
        rider = Rider(
            user_id=user.id,
            name=user.name,
            capacity=payload.rider_capacity or settings.default_rider_capacity,
            active_orders=0,
            is_online=False,
        )
        db.add(rider)
        await db.flush()
        rider_id = rider.id
    elif payload.role == UserRole.RESTAURANT:
        restaurant = Restaurant(
            owner_user_id=user.id,
            name=payload.restaurant_name or f"{user.name}'s Kitchen",
            lat=payload.lat if payload.lat is not None else 12.9716,
            lng=payload.lng if payload.lng is not None else 77.5946,
        )
        db.add(restaurant)
        await db.flush()
        restaurant_id = restaurant.id

    await db.commit()

    token = create_access_token(
        user_id=user.id,
        role=user.role,
        email=user.email,
        rider_id=rider_id,
        restaurant_id=restaurant_id,
    )
    return AuthResponse(
        token=token,
        user=UserProfile(
            id=user.id,
            email=user.email,
            name=user.name,
            role=UserRole(user.role),
            rider_id=rider_id,
            restaurant_id=restaurant_id,
        ),
    )


@router.post("/login", response_model=AuthResponse)
async def login(payload: LoginRequest, db: DbDep) -> AuthResponse:
    email = payload.email.strip().lower()
    result = await db.execute(select(User).where(User.email == email))
    user = result.scalar_one_or_none()
    if user is None or not verify_password(payload.password, user.password_hash):
        raise AppError(
            code="INVALID_CREDENTIALS",
            message="Invalid email or password",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    rider_id: str | None = None
    restaurant_id: str | None = None

    if user.role == UserRole.RIDER.value:
        rider_res = await db.execute(select(Rider.id).where(Rider.user_id == user.id))
        rider_id = rider_res.scalar_one_or_none()
    elif user.role == UserRole.RESTAURANT.value:
        rest_res = await db.execute(
            select(Restaurant.id).where(Restaurant.owner_user_id == user.id).limit(1)
        )
        restaurant_id = rest_res.scalar_one_or_none()

    token = create_access_token(
        user_id=user.id,
        role=user.role,
        email=user.email,
        rider_id=rider_id,
        restaurant_id=restaurant_id,
    )
    return AuthResponse(
        token=token,
        user=UserProfile(
            id=user.id,
            email=user.email,
            name=user.name,
            role=UserRole(user.role),
            rider_id=rider_id,
            restaurant_id=restaurant_id,
        ),
    )


@router.get("/me", response_model=UserProfile)
async def get_me(user: CurrentUserDep, db: DbDep) -> UserProfile:
    result = await db.execute(select(User).where(User.id == user.user_id))
    record = result.scalar_one_or_none()
    if record is None:
        raise AppError(
            code="NOT_FOUND",
            message="User account not found",
            status_code=status.HTTP_404_NOT_FOUND,
        )
    return UserProfile(
        id=record.id,
        email=record.email,
        name=record.name,
        role=UserRole(record.role),
        rider_id=user.rider_id,
        restaurant_id=user.restaurant_id,
    )
