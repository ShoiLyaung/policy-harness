import pytest


@pytest.fixture
def rig_modules(request):
    return (request.path.parent.name,)
