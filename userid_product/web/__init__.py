"""Independent UserID HTTP factory. Importing starts no listener or worker."""
API_VERSION="p24-userid-http-1"


def create_app(*args,**kwargs):
    from .app import create_app as factory
    return factory(*args,**kwargs)
