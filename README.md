# RIPE Atlas Outage Detection
In order to run the client side detection for the year of 2025 just run detector/detectors/timestamp/disconnection_detector_stream_based.py
To run the server side detection for the year of 2025 just run detector/detectors/timestamp/dest_client_root_det.py

In order to enable asn detection look for "ENABLE ASN" and uncomment the lines in the code

#Adjusting
At the top of each file you will find the Configurable fields such as START_TIMESTAMP,  END_TIMESTAMP, ROLLING_WINDOW_SIZE etc. Adjust based on your needs.

They are preset with short time frames for testing purposes. You can adjust them to run for the whole year of 2025 or any other time frame you want.