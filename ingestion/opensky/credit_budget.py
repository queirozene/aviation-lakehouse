import datetime


class CreditBudget:
    """Rastreia o consumo diario de creditos e para proativamente antes de estourar."""

    def __init__(self, daily_budget, credits_per_call):
        self.daily_budget = daily_budget
        self.credits_per_call = credits_per_call
        self.used_today = 0
        self._current_day = datetime.date.today()

    def _maybe_reset(self):
        today = datetime.date.today()
        if today != self._current_day:
            self._current_day = today
            self.used_today = 0

    def can_afford(self):
        self._maybe_reset()
        return self.used_today + self.credits_per_call <= self.daily_budget

    def record_usage(self):
        self.used_today += self.credits_per_call

    def seconds_until_reset(self):
        tomorrow = datetime.datetime.combine(
            self._current_day + datetime.timedelta(days=1),
            datetime.time.min,
        )
        return max(0, (tomorrow - datetime.datetime.now()).total_seconds())
