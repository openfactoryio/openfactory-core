""" OpenFactory exceptions. """


class DockerComposeException(Exception):
    """ Docker compose returned an error. """
    pass


class OFAConfigurationException(Exception):
    """ Something is misconfigured. """
    pass


class OFAException(Exception):
    """ A general error in OpenFactory. """
    pass


class OFANATSDiscoveryException(OFAException):
    """ Failed to discover the NATS cluster for an asset. """
    pass
