from setuptools import setup, find_packages

setup(
    name='ndvi_processor',
    version='0.1',
    packages=find_packages(),
    install_requires=[
        'dask[complete]',
        'distributed',
        'rasterio',
        'xarray',
        'matplotlib',
        'numpy',
        'scipy',
        'gdal',
        's3fs',
        'boto3'
    ],
    entry_points={
        'console_scripts': [
            'ndvi-scheduler = ndvi_processor.cluster:start_scheduler',
            'ndvi-worker = ndvi_processor.cluster:start_worker',
            'ndvi-processor = ndvi_processor.processor:main'
        ]
    }
)