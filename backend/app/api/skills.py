from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.database import get_db
from app.api.query_limits import POSTGRESQL_MAX_LIMIT
from app.repositories.skill_repository import SkillRepository

router = APIRouter(prefix="/skills", tags=["skills"])


class SkillSearchItemSchema(BaseModel):
    id: str
    name: str
    category: str | None = None


class SkillSearchResponseSchema(BaseModel):
    skills: list[SkillSearchItemSchema] = Field(default_factory=list)


class SkillCategoriesResponseSchema(BaseModel):
    categories: list[str] = Field(default_factory=list)


@router.get("/search", response_model=SkillSearchResponseSchema)
def search_skills(
    q: str,
    limit: int = Query(10, ge=0, le=POSTGRESQL_MAX_LIMIT),
    db: Session = Depends(get_db),
):
    """Search skills for autocomplete"""
    repo = SkillRepository()
    skills = repo.search_skills(db, q, limit)
    return {
        "skills": [
            {
                "id": str(s.id),
                "name": s.name,
                "category": s.category_name,
            }
            for s in skills
        ]
    }


@router.get("/categories", response_model=SkillCategoriesResponseSchema)
def get_skill_categories(db: Session = Depends(get_db)):
    """Get all skill categories"""
    repo = SkillRepository()
    return {"categories": repo.get_visible_categories(db)}
