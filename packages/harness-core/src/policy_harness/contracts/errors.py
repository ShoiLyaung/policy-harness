class ContractConfigError(RuntimeError):
    """The configured local contract bundle is missing or invalid."""


class LocalContractError(ValueError):
    """A local value cannot be encoded or submitted under the contract."""
