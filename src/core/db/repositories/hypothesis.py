from src.core.db.models import Hypothesis
from src.core.db.repositories.base import BaseRepository


class HypothesisRepository(BaseRepository[Hypothesis]):
    model = Hypothesis
