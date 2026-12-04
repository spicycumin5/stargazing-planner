FROM astrocrpublic.azurecr.io/runtime:3.3-9

# Planetary positions for Skyfield. Kept outside include/, which is replaced by your local folder at runtime.
RUN python -c "from skyfield.api import Loader; Loader('/usr/local/airflow/ephemeris')('de421.bsp')"
