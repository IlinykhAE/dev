def main(players, tacts, index=0):
    if len(players) < 2:
        return players
    pos_del = (tacts + index) % len(players) - 1
    players.pop(pos_del)
    if pos_del == -1:
        pos_del = 0
    return main(players, tacts, pos_del)


players = [num for num in range(1, int(input()) + 1)]
tacts = int(input())
winner = main(players, tacts)[0]
print(winner)
