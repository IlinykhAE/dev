from datetime import datetime, timedelta


def input_paths(date, depth) -> list[str]:
    local_date = datetime.strptime(date, '%Y-%m-%d')
    data_path = []
    for day in range(depth):
        curr_date = local_date - timedelta(days=day)
        data_path.append(f'/user/ilinykhae/data/events/date={str(curr_date.date())}/event_type=message')
    return data_path
