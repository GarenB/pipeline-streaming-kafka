FROM bitnamilegacy/kafka

# copy of the topic creation script
COPY --chmod=755 create-topic.sh /create-topic.sh

# run the script at startup
CMD ["/create-topic.sh"]
