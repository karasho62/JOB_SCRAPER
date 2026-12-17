from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.schemas.recommendations import JobRecommendationSchema

from app.services.job_recommendation_service import _combined_score


def test_related_jobs_uses_semantic_skill_and_freshness_weights() -> None:
    assert _combined_score(0.97, 1.0, 1.0) == pytest.approx(0.976)
    assert _combined_score(1.0, 0.0, 0.0) == pytest.approx(0.80)
    assert _combined_score(0.0, 1.0, 0.0) == pytest.approx(0.15)
    assert _combined_score(0.0, 0.0, 1.0) == pytest.approx(0.05)


@pytest.mark.parametrize("origin", ["manual_entry", "social_post", "jobsdb"])
def test_recommendation_governs_only_source_owned_employment_types(origin):
    payload = {
        "id": uuid4(),
        "job_id": "example",
        "origin": origin,
        "title": "Platform Engineer",
        "employment_types": [{"code": "full_time", "label": "Full-time", "sort_order": 1}],
        "job_intelligence_availability": {"source_attributes": {"available": False}, "skills": {}},
    }
    if origin == "jobsdb":
        with pytest.raises(ValidationError, match="Unavailable Source Job Attributes"):
            JobRecommendationSchema.model_validate(payload)
    else:
        result = JobRecommendationSchema.model_validate(payload)
        assert result.employment_types[0].code == "full_time"
