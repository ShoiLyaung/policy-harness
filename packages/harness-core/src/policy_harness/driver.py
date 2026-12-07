from .kernel import Kernel


class Driver:
    def __init__(self, kernel: Kernel) -> None:
        self.kernel = kernel

    def step(self) -> bool:
        return self.kernel.step()

    def run_until_idle(self, max_steps: int = 1000) -> None:
        for _ in range(max_steps):
            if not self.step():
                return
        raise RuntimeError("driver did not become idle")
