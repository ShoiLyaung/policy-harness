from ...binding import CardPins
from ...contracts.operations import Valid
from ...s1.client import CoreExecutionClient


class Registry(CardPins):
    def refresh(self, client: CoreExecutionClient) -> bool:
        health, cards = client.health(), client.capabilities()
        if not isinstance(health, Valid) or not isinstance(cards, Valid):
            return False
        service = health.value
        profiles = service["profiles"]
        if (
            service["status"] != "ok"
            or not isinstance(profiles, list)
            or "core-execution" not in profiles
        ):
            return False
        new = Registry(self.contracts, self.bundles)
        for card in cards.value:
            new.register(card)
        self._pins.update(new._pins)
        self._live = new._live
        return True
