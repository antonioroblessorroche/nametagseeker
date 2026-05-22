import { Component, OnInit } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { HttpClient, HttpHeaders } from '@angular/common/http';

interface SkinItem {
  name: string;
  rarity: string;
}

interface UrlItem {
  state: string;
  url: string;
  price: string;
  volume: string;
}

@Component({
  selector: 'app-root',
  standalone: true,
  imports: [CommonModule, FormsModule],
  templateUrl: './app.html',
  styleUrls: ['./app.css']
})
export class App implements OnInit {
  weapons: string[] = [];
  skins: SkinItem[] = [];
  
  selectedWeapon: string = '';
  selectedSkin: string = '';

  results: UrlItem[] = [];
  loading: boolean = false;
  message: string = '';
  
  private apiKey = 'my-portfolio-api-key';

  constructor(private http: HttpClient) {}

  ngOnInit() {
    this.loadWeapons();
  }

  private get headers(): HttpHeaders {
    return new HttpHeaders().set('apikey', this.apiKey);
  }

  loadWeapons() {
    const host = window.location.hostname;
    this.http.get<string[]>(`http://${host}:8000/api/weapons`, { headers: this.headers }).subscribe(data => this.weapons = data);
  }

  onWeaponChange() {
    this.selectedSkin = '';
    this.skins = [];
    if (this.selectedWeapon) {
      const host = window.location.hostname;
      this.http.get<SkinItem[]>(`http://${host}:8000/api/weapons/${encodeURIComponent(this.selectedWeapon)}/skins`, { headers: this.headers })
        .subscribe(data => this.skins = data);
    }
  }

  loadMarketData() {
    if (!this.selectedWeapon || !this.selectedSkin) return;
    this.loading = true;
    this.results = [];
    this.message = ''; // Reset message
    const host = window.location.hostname;
    this.http.get<any>(`http://${host}:8000/api/urls?weapon=${encodeURIComponent(this.selectedWeapon)}&skin=${encodeURIComponent(this.selectedSkin)}`, { headers: this.headers })
      .subscribe({
        next: (res) => {
          this.results = res.urls;
          this.loading = false;
          
          // Check for rate limit
          const isRateLimited = this.results.every(item => item.price === 'N/A' && item.volume === '0');
          if (isRateLimited) {
            this.message = "⚠️ Rate Limit de Steam alcanzado. Por favor, espera unos minutos antes de volver a intentarlo para esta arma.";
          }
        },
        error: () => {
          this.loading = false;
          this.message = "❌ Error al obtener datos de Steam.";
        }
      });
  }

  sendToTelegram(item: UrlItem) {
    const host = window.location.hostname;
    const payload = { weapon: this.selectedWeapon, skin: this.selectedSkin + " (" + item.state + ")" };
    this.http.post<any>(`http://${host}:8000/api/search`, payload, { headers: this.headers }).subscribe(res => {
      this.message = "¡Notificación enviada!";
      setTimeout(() => this.message = '', 3000);
    });
  }

  resume() {
    const host = window.location.hostname;
    this.http.post<any>(`http://${host}:8000/api/resume`, {}, { headers: this.headers }).subscribe({
      next: (res) => {
        this.message = "✅ " + res.status;
        setTimeout(() => this.message = '', 4000);
      },
      error: () => {
        this.message = "❌ Error al reanudar las tareas.";
      }
    });
  }

  cancelCurrent() {
    const host = window.location.hostname;
    this.http.post<any>(`http://${host}:8000/api/cancel`, {}, { headers: this.headers }).subscribe({
      next: (res) => {
        this.message = "🛑 " + res.status;
        setTimeout(() => this.message = '', 4000);
      },
      error: () => {
        this.message = "❌ Error al cancelar.";
      }
    });
  }

  getRarityColor(rarity: string): string {
    switch(rarity) {
      case 'Consumer Grade': return 'gray';
      case 'Industrial Grade': return 'lightblue';
      case 'Mil-Spec Grade': return 'blue';
      case 'Restricted': return 'purple';
      case 'Classified': return 'pink';
      case 'Covert': return 'red';
      default: return 'black';
    }
  }

  getRarityHeart(rarity: string): string {
    switch(rarity) {
      case 'Consumer Grade': return '🩶';
      case 'Industrial Grade': return '🩵';
      case 'Mil-Spec Grade': return '💙';
      case 'Restricted': return '💜';
      case 'Classified': return '🩷';
      case 'Covert': return '❤️';
      default: return '';
    }
  }
}
