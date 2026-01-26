FROM ubuntu AS build

WORKDIR /tmp

RUN apt update && \
    apt install -y curl tar xz-utils && \
    mkdir ffmpeglib && \
    cd ffmpeglib && \
    curl -L https://github.com/BtbN/FFmpeg-Builds/releases/download/latest/ffmpeg-master-latest-linux64-gpl.tar.xz -o ffmpeg.tar.xz && \
    tar -xJf ffmpeg.tar.xz && \
    mv ffmpeg-master-latest-linux64-gpl/bin/ffprobe /tmp/ffprobe

FROM public.ecr.aws/lambda/nodejs:24 AS tsbuild

WORKDIR ${LAMBDA_TASK_ROOT}

COPY package*.json ./
RUN npm install
COPY tsconfig.json ./
COPY index.ts ./
RUN npm run build

FROM public.ecr.aws/lambda/nodejs:24 AS final

WORKDIR ${LAMBDA_TASK_ROOT}

COPY package*.json ./
RUN npm install --omit=dev

COPY --from=build /tmp/ffprobe /usr/local/bin/ffprobe

COPY --from=tsbuild ${LAMBDA_TASK_ROOT}/dist/index.js ./index.js

CMD ["index.main"]