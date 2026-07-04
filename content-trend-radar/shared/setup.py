from setuptools import setup

setup(
    name="shared",
    version="1.0.0",
    package_dir={"shared": "."},
    packages=["shared", "shared.models"],
    install_requires=[],
    description="Shared models and utilities for Content Trend Radar services",
)
