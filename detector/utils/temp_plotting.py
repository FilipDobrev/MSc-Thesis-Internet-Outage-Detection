import matplotlib.pyplot as plt

# Data
event_counts = {1: 489, 2: 13, 3: 9, 4: 3, 5: 1, 8: 1}

# Sort by keys for better visualization
sorted_data = dict(sorted(event_counts.items()))
x_values = list(sorted_data.keys())
y_values = list(sorted_data.values())

# Color scheme
colors = ['#FF6F61']

# Create figure
plt.figure(figsize=(12, 7))
bars = plt.bar(x_values, y_values, color=colors, linewidth=1.5)

# Adjust y-axis limit to add space at the top
plt.ylim(0, max(y_values) * 1.065)

# Add value labels on top of bars
for bar in bars:
    height = bar.get_height()
    plt.text(bar.get_x() + bar.get_width()/2., height,
             f'{int(height)}',
             ha='center', va='bottom', fontsize=18, fontweight='bold')

# Labels and title
plt.xlabel('Number of Events per Timestamp', fontsize=18, fontweight='bold')
plt.ylabel('Number of Timestamps', fontsize=18, fontweight='bold')
plt.title(f'Timestamp Event-Count Distribution\n',
          fontsize=16, fontweight='bold')
plt.xticks(x_values, fontsize=15)
plt.yticks(fontsize=15)
plt.grid(axis='y', alpha=0.3, linestyle='--')

plt.tight_layout()
plt.show()