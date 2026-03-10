Rails.application.routes.draw do
  # Define your application routes per the DSL in https://guides.rubyonrails.org/routing.html

  # Reveal health status on /up that returns 200 if the app boots with no exceptions, otherwise 500.
  # Can be used by load balancers and uptime monitors to verify that the app is live.
  get "up" => "rails/health#show", as: :rails_health_check

  # Render dynamic PWA files from app/views/pwa/* (remember to link manifest in application.html.erb)
  # get "manifest" => "rails/pwa#manifest", as: :pwa_manifest
  # get "service-worker" => "rails/pwa#service_worker", as: :pwa_service_worker

  # Defines the root path route ("/")
  # root "posts#index"
  require "sidekiq/web"
  mount Sidekiq::Web => "/sidekiq"

  resources :download_tasks, only: [ :index, :new, :create, :show, :destroy ] do
    member do
      get :status_feed # For real-time progress updates
      get :open_file   # To serve/open the downloaded file
      post :pause      # Pause download
      post :resume     # Resume download
    end
  end
  # root 'download_tasks#index'
  root "pages#home"
end
