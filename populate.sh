count=1
while true; do
    echo "{\"vendor\": \"MyApp\", \"event_id\": \"101\", \"name\": \"LoginSuccess\", \"user\": \"user-$count\"}" >> logs/test.log
    echo $count
    (( count++ ))
    sleep 0.00001
done
