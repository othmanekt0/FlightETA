FROM node:22-slim AS cesium
RUN npm pack cesium@1.148.1 && tar xf cesium-*.tgz package/Build/Cesium

FROM python:3.13-slim
RUN pip install --no-cache-dir mysql-connector-python==9.4.0
WORKDIR /www
COPY --from=cesium /package/Build/Cesium cesium
ADD https://raw.githubusercontent.com/CesiumGS/cesium/1.148/Apps/SampleData/models/CesiumAir/Cesium_Air.glb avion.glb
RUN chmod 644 avion.glb
COPY index.html catalogue.html ./
COPY serveur.py /serveur.py
USER nobody
CMD ["python", "-u", "/serveur.py"]
