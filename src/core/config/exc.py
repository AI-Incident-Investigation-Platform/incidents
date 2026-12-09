class ConfigIncompleteError(RuntimeError):
    def __init__(self, missing: tuple[str, ...]) -> None:
        self.missing = missing
        super().__init__("Не заданы обязательные настройки: " + ", ".join(missing))
